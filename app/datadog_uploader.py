import requests
from requests.adapters import HTTPAdapter
import json
import _snowflake
from typing import List,Dict,Literal
from datadog_proto.agent_payload_pb2 import AgentPayload
from datadog_proto.tracer_payload_pb2 import TracerPayload, TraceChunk
from datadog_proto.span_pb2 import Span
from urllib3.util import Retry

# Datadog logs intake limits: https://docs.datadoghq.com/api/latest/logs/#send-logs
# - max 5MB uncompressed payload per request
# - max 1MB per individual log entry
# - max 1000 entries per request
MAX_LOG_VALUE_BYTES = 100 * 1024
MAX_LOG_PAYLOAD_BYTES = 4 * 1024 * 1024  # stay comfortably under the 5MB limit
MAX_LOGS_PER_REQUEST = 1000
TRUNCATION_SUFFIX = '...[truncated]'

def truncate_utf8(value, max_bytes:int=MAX_LOG_VALUE_BYTES):
    """Truncates a string so that its UTF-8 encoding is at most max_bytes (including the suffix)."""
    if not isinstance(value, str):
      return value
    encoded = value.encode('utf-8')
    if len(encoded) <= max_bytes:
      return value
    suffix = TRUNCATION_SUFFIX.encode('utf-8')
    return encoded[:max_bytes - len(suffix)].decode('utf-8', errors='ignore') + TRUNCATION_SUFFIX


def translate_trace_id(trace_id):
    if trace_id is None:
      return 0
    try:
      return int(str(trace_id), 16) & 0xFFFFFFFFFFFFFFFF
    except:
      raise ValueError(f"Invalid trace_id: {trace_id}")

def translate_span_id(span_id):
    if span_id is None:
      return 0
    try:
      return int(str(span_id), 16)
    except:
      raise ValueError(f"Invalid span_id: {span_id}")

class DatadogUploader:
    def __init__(self):
      self._log_messages:List[Dict]=[]
      self._metrics_events:List[Dict]=[]
      self._span_messages:List[Dict]=[]
      self.api_key = _snowflake.get_generic_secret_string('api_key')
      retry_strategy = Retry(
        total=20,  # maximum number of retries
        status_forcelist=[403, 429, 500, 502, 503, 504],  # the HTTP status codes to retry on
        backoff_factor=1,  # exponential backoff factor
        backoff_max=60,  # maximum backoff time in seconds,
        connect=5,
        read=5,
      )
      adapter = HTTPAdapter(max_retries=retry_strategy)
      # create a new session object
      self._session = requests.Session()
      self._session.mount("http://", adapter)
      self._session.mount("https://", adapter)


    def process(self, record_type:Literal['SPAN','SPAN_EVENT','LOG'],payload:Dict):
      if record_type in ['SPAN','SPAN_EVENT']:
        self._span_messages.append(payload)
      elif record_type == 'LOG':
        # oversized log values cause the whole batch to be rejected by Datadog (413), so truncate them on read
        if 'VALUE' in payload:
          payload['VALUE'] = truncate_utf8(payload['VALUE'])
        self._log_messages.append(payload)
      elif record_type == 'METRIC':
        self._metrics_events.append(payload)
      elif record_type == 'EVENT':
        # these are typically system audit things, like task completion
        pass
      else:
        raise ValueError(f"Unknown record type: {record_type}")

      if len(self._span_messages) >= 100:
        yield from self.do_span_messages_upload()
      if len(self._log_messages) >= 50:
        yield from self.do_log_messages_upload()
      if len(self._metrics_events) >= 100:
        yield from self.do_metrics_upload()

    def do_log_messages_upload(self):
      if len(self._log_messages) > 0:
        # We use a logger which automatically adds trace and span IDs to the log messages
        # We need to take these, convert them to the datadog format (ints), and add them to the expected location for log-trace correlation
        # https://docs.datadoghq.com/tracing/other_telemetry/connect_logs_and_traces/python/
        for log_message in self._log_messages:
          if 'TRACE' in log_message:
            if 'trace_id' in log_message['TRACE']:
              log_message['trace_id'] = translate_trace_id(log_message['TRACE']['trace_id'])
            if 'span_id' in log_message['TRACE']:
              log_message['span_id'] = translate_span_id(log_message['TRACE']['span_id'])
          
          if 'RECORD_ATTRIBUTES' in log_message:
            if 'trace_id' in log_message['RECORD_ATTRIBUTES']:
              log_message['trace_id'] = translate_trace_id(log_message['RECORD_ATTRIBUTES']['trace_id'])
            if 'span_id' in log_message['RECORD_ATTRIBUTES']:
              log_message['span_id'] = translate_span_id(log_message['RECORD_ATTRIBUTES']['span_id'])
          
          if 'trace_id' in log_message:
            log_message['dd.trace_id'] = str(log_message['trace_id'])
          if 'span_id' in log_message:
            log_message['dd.span_id'] = str(log_message['span_id'])

          log_message['service'] = log_message.get('service', 'unknown')
          log_message['message'] = log_message.get('VALUE', None)
          del log_message['VALUE']
          log_message['status'] = log_message.get('RECORD', {}).get('severity_text', None)
          if log_message.get('status', None) in ['ERROR','CRITICAL']:
            log_message['error.message'] = log_message.get('message', None)
          
          if 'RECORD_ATTRIBUTES' in log_message:
            if 'exception.message' in log_message['RECORD_ATTRIBUTES']:
              log_message['error.stack'] = truncate_utf8(log_message['RECORD_ATTRIBUTES']['exception.message'])

        # split into batches that stay under Datadog's payload size limit
        batch:List[Dict] = []
        batch_bytes = 2  # the enclosing []
        for log_message in self._log_messages:
          message_bytes = len(json.dumps(log_message, default=str).encode('utf-8')) + 1  # +1 for the separating comma
          if batch and (batch_bytes + message_bytes > MAX_LOG_PAYLOAD_BYTES or len(batch) >= MAX_LOGS_PER_REQUEST):
            yield from self._post_logs(batch)
            batch = []
            batch_bytes = 2
          batch.append(log_message)
          batch_bytes += message_bytes
        if batch:
          yield from self._post_logs(batch)
        self._log_messages=[]

    def _post_logs(self, batch:List[Dict]):
      response = self._session.post(
        "https://http-intake.logs.us3.datadoghq.com/api/v2/logs",
        data=json.dumps(batch, default=str),
        headers={
          "DD-API-KEY":self.api_key,
          "Content-Type":"application/json"
        })
      response.raise_for_status()
      yield (response.text,)
    
    def do_metrics_upload(self):
      if len(self._metrics_events) > 0:
        # https://docs.datadoghq.com/api/latest/metrics/#submit-metrics
        metrics_to_upload = []
        for metric in self._metrics_events:
          # The type of metric. The available types are 0 (unspecified), 1 (count), 2 (rate), and 3 (gauge). Allowed enum values: 0,1,2,3
          metric_type_raw:Literal['sum','count','rate','gauge'] = metric.get('RECORD').get('metric_type')
          metric_type_number:Literal[0,1,2,3] = 0
          if metric_type_raw == 'sum':
            metric_type_number = 3 # using gauge because the sums coming from Snowflake are cumulative
          elif metric_type_raw == 'count':
            metric_type_number = 1
          elif metric_type_raw == 'rate':
            metric_type_number = 2
          elif metric_type_raw == 'gauge':
            metric_type_number = 3
          # the RECORD_ATTRIBUTES are name-value pairs that we can use for slicing and dicing the metrics in datadog
          # e.g. {  "stream_name": "stream_b","sync_slug": "my-sync-slug", "direction": "inbound" }
          # we will convert these to a list of Datadog tags (key:value)
          tags = []
          for key, value in metric.get('RECORD_ATTRIBUTES', {}).items():
            tags.append(f"{key}:{value}")
          # same for RESOURCE_ATTRIBUTES except we will exclude any keys containing 'query'
          for key, value in metric.get('RESOURCE_ATTRIBUTES', {}).items():
            if 'query' not in key.lower():
              tags.append(f"{key}:{value}")
          metrics_to_upload.append({
            "metric": metric.get('RECORD').get('metric').get('name', 'unknown'), # type: ignore
            "points": [{
              "timestamp": int(metric.get('date', 0)),
              "value": float(metric.get('VALUE', 0))
            }],
            #"resources": resources,
            "type": metric.get('type', metric_type_number),
            "unit": metric.get('RECORD').get('metric').get('unit', 'unknown'), # type: ignore
            "tags": tags,
          })
        #for metric in metrics_to_upload:
        #  yield ("Uploading metric: " + str(metric),)
        response = self._session.post(
          "https://api.us3.datadoghq.com/api/v2/series",
          json={"series": metrics_to_upload},
          headers={
            "DD-API-KEY":self.api_key
          })
        response.raise_for_status()    
        self._metrics_events=[]
        yield (response.text,)

    def do_span_messages_upload(self,):
      if len(self._span_messages) > 0:
        
        # we have to restructure the Snowflake span records, and also convert all the trace IDs to datadog format (ints)
        # Snowflake SPAN records look like this:
        # RECORD column:
        # {
        #   "kind": "SPAN_KIND_INTERNAL",
        #   "name": "invoke_plugin",
        #   "parent_span_id": "d64c3ec6b8aafb16",
        #   "status": {
        #     "code": "STATUS_CODE_UNSET"
        #   }
        # }
        # TRACE column:
        # {
        #   "span_id": "268a33e0301d1b78",
        #   "trace_id": "01b887a035284edeab312449ad9c603a"
        # }
        # SCOPE column:
        # {
        #   "name": "omnata_plugin_runtime"
        # }
        # TIMESTAMP:
        # 2024-11-21 21:59:50.616
        # RECORD_ATTRIBUTES:
        # {
        #    "stream_name": "issues"
        # }
        # (they don't all look like that, but that's the general idea)
        # RESOURCE_ATTRIBUTES:
        # {
        #   "db.user": "SYSTEM",
        #   "snow.application.id": 16756,
        #   "snow.application.name": "PLUGIN_JIRA_APP_DEV_JAMES",
        #   "snow.database.id": 16756,
        #   "snow.database.name": "PLUGIN_JIRA_APP_DEV_JAMES",
        #   "snow.executable.id": 996111,
        #   "snow.executable.name": "SYNC(SYNC_REQUEST OBJECT):OBJECT",
        #   "snow.executable.runtime.version": "3.10",
        #   "snow.executable.type": "PROCEDURE",
        #   "snow.owner.id": 44167,
        #   "snow.owner.name": "PLUGIN_JIRA_APP_DEV_JAMES",
        #   "snow.patch": 29,
        #   "snow.query.id": "01b8871c-3203-d84a-0000-81c10608d0d6",
        #   "snow.schema.id": 306220,
        #   "snow.schema.name": "PLUGIN",
        #   "snow.session.id": 142665956208686,
        #   "snow.session.role.primary.id": 84360,
        #   "snow.session.role.primary.name": "OMNATA_APP_JAMES",
        #   "snow.user.id": 0,
        #   "snow.version": "DEVELOPMENT",
        #   "snow.warehouse.id": 1,
        #   "snow.warehouse.name": "COMPUTE_WH",
        #   "telemetry.sdk.language": "python"
        # }
        # spans are grouped by trace_id
        trace_chunks:List[TraceChunk] = []
        tracer_payload = TracerPayload()
        #tracer_payload.container_i_d = "835a9719-1797-400d-acb9-c8090ea7a487" #uuid.uuid4().urn.removeprefix("urn:uuid:")
        #tracer_payload.language_name = "python"
        #tracer_payload.language_version = "3.10.9"
        #tracer_payload.tracer_version = "2.17.0"
        tracer_payload.env = "production"
        #tracer_payload.app_version = "1"
        
        traces:Dict[int,List[Dict]] = {}
        for span_message in self._span_messages:
          trace_id = translate_trace_id(span_message.get('TRACE',{}).get('trace_id', '0'))
          if trace_id not in traces:
            traces[trace_id] = []
          span_id = translate_span_id(span_message.get('TRACE',{}).get('span_id', '0'))
          traces[trace_id].append({
            "service": span_message.get('service', 'unknown'),
            "name": span_message.get('SCOPE',{}).get('name', 'unknown'),
            "resource": span_message.get('RECORD',{}).get('name', 'unknown'),
            "trace_id": trace_id,
            "span_id": span_id,
            "parent_id": translate_span_id(span_message.get('RECORD',{}).get('parent_span_id', 0)),
            "start": span_message.get('date', 0),
            "duration": span_message.get('duration', 0),
            "meta": {
              **span_message.get('RECORD_ATTRIBUTES', {}),
              **span_message.get('RESOURCE_ATTRIBUTES', {})
            }
          })
        
        for trace_id, spans_list in traces.items():
          spans:List[Span] = []
          for span in spans_list:
            meta = span.get('meta', {})
            # all the meta keys need to be strings
            for key, value in meta.items():
              # dicts and lists become json strings
              if isinstance(value, dict) or isinstance(value, list):
                meta[key] = json.dumps(value) 
              else:
                meta[key] = str(value)
            spans.append(Span(
              service=str(span.get('service', 'unknown')).lower(),
              name=span.get('name', 'unknown'),
              resource=span.get('resource', 'unknown'),
              traceID=trace_id,
              spanID=span.get('span_id', 0),
              parentID=span.get('parent_id', 0),
              start=span.get('start', 0),
              duration=span.get('duration', 0),
              meta=meta,
              error=0,
              type="custom",
            ))
          trace_chunk = TraceChunk(
            priority = 1,
            spans = spans
          )
          trace_chunks.append(trace_chunk)
        agent_payload = AgentPayload(tracerPayloads = [
          TracerPayload(chunks=trace_chunks)
        ])
        url = "https://trace.agent.us3.datadoghq.com/api/v0.2/traces"
        headers = {
            "Dd-Api-Key": self.api_key,
            "X-Datadog-Trace-Count": str(len(traces)),
            "Datadog-Send-Real-Http-Status": "true",
            "Content-Type": "application/x-protobuf",
            "X-Datadog-Reported-Languages": "python",
            "User-Agent": "Datadog Trace Agent/7.59.0",
        }
        agent_payload_serialized = agent_payload.SerializeToString()
        response = self._session.post(url, headers=headers, data=agent_payload_serialized)
        response.raise_for_status()
        self._span_messages=[]
        yield (response.text,)

    def end_partition(self):
      yield from self.do_log_messages_upload()
      yield from self.do_span_messages_upload()
      yield from self.do_metrics_upload()