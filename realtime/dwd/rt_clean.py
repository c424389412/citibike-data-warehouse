import json
from pyflink.common import Types, Time, WatermarkStrategy, Duration
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import Encoder
from pyflink.datastream import StreamExecutionEnvironment, CheckpointingMode
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor, StateTtlConfig
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer, KafkaSink, KafkaRecordSerializationSchema
from pyflink.datastream.connectors import DeliveryGuarantee
from pyflink.datastream.connectors.file_system import FileSink, RollingPolicy
from rt_logic import decode,metadata,status

ROOT='hdfs://hadoop01:9000/bike-dw/realtime'
PREFIX='bike.rt.'

def decode_record(raw):
    e,p,err=decode(raw)
    return raw,e,p,err


class Stamp(TimestampAssigner):
    def extract_timestamp(self,value,record_timestamp):
        _,e,_,_=value
        return e['feed_updated_at']*1000 if e else 0


def key(record):
    _,e,_,_=record
    return e['station_id'] if e else '__invalid__'

class Clean(KeyedProcessFunction):
    def open(self,ctx):
        def state(name,hours):
            d=ValueStateDescriptor(name,Types.STRING())
            d.enable_time_to_live(StateTtlConfig.new_builder(Time.hours(hours)).build())
            return ctx.get_state(d)
        self.dim=state('metadata-v1',48)
        self.prev=state('status-v1',24)
    def process_element(self,record,ctx):
        raw,e,p,err=record
        def reject(reason):
            return json.dumps(dict(kind='reject',reason=reason,raw=raw),ensure_ascii=False)
        if err:
            yield reject(err); return
        t=e['feed_updated_at']*1000
        try:
            if e['feed']=='station_information':
                old=json.loads(self.dim.value() or 'null')
                if old and t<old['event_ms']:
                    yield reject('metadata_out_of_order'); return
                if old and old['event_id']==e['event_id']: return
                d=dict(metadata(p),event_ms=t,event_id=e['event_id'])
                self.dim.update(json.dumps(d))
                yield json.dumps(dict(d,kind='dimension',station_id=e['station_id']),ensure_ascii=False)
                return
            old=json.loads(self.prev.value() or 'null')
            if old and old['event_id']==e['event_id']: return
            if old and t<=old['event_ms']:
                yield reject('status_non_monotonic'); return
            if t<=ctx.timer_service().current_watermark():
                yield reject('status_late'); return
            d=json.loads(self.dim.value() or 'null')
            # No future-dated dimension enrichment; missing dimension remains explicit.
            d={k:v for k,v in d.items() if k not in ('event_ms','event_id')} if d and d['event_ms']<=t else None
            out=status(e,p,d,old)
            self.prev.update(json.dumps(out))
            yield json.dumps(out,ensure_ascii=False,allow_nan=False)
        except (ValueError,TypeError,KeyError,OverflowError) as ex:
            yield reject('invalid_payload:'+str(ex))


def route(s,kind,topic):
    sink=(KafkaSink.builder().set_bootstrap_servers('kafka:9092')
          .set_record_serializer(KafkaRecordSerializationSchema.builder().set_topic(topic).set_value_serialization_schema(SimpleStringSchema()).build())
          .set_delivery_guarantee(DeliveryGuarantee.EXACTLY_ONCE).set_transactional_id_prefix('bike-rt-b-'+kind+'-')
          .set_property('transaction.timeout.ms','300000').build())
    s.filter(lambda x:json.loads(x)['kind']==kind).sink_to(sink).uid('sink-'+kind)


def main():
    env=StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    env.enable_checkpointing(30000,CheckpointingMode.EXACTLY_ONCE)
    env.get_checkpoint_config().set_checkpoint_storage_dir(ROOT+'/checkpoints/clean')
    source=(KafkaSource.builder().set_bootstrap_servers('kafka:9092').set_topics(PREFIX+'ods.station_information.v1',PREFIX+'ods.station_status.v1').set_group_id('bike-rt-b-clean-v1').set_starting_offsets(KafkaOffsetsInitializer.earliest()).set_value_only_deserializer(SimpleStringSchema()).build())
    raw=env.from_source(source,WatermarkStrategy.no_watermarks(),'gbfs-ods').uid('ods-source')
    archive=(FileSink.for_row_format(ROOT+'/ods',Encoder.simple_string_encoder()).with_rolling_policy(RollingPolicy.default_rolling_policy(part_size=16*1024*1024)).build())
    raw.sink_to(archive).uid('ods-archive')
    decoded=raw.map(decode_record,output_type=Types.PICKLED_BYTE_ARRAY()).name("decode-once").uid("decode-once-v2")
    stamped=decoded.assign_timestamps_and_watermarks(WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_minutes(2)).with_timestamp_assigner(Stamp()).with_idleness(Duration.of_minutes(3)))
    result=stamped.key_by(key,key_type=Types.STRING()).process(Clean(),output_type=Types.STRING()).uid('station-clean')
    for kind,topic in [('status',PREFIX+'dwd.station_status.v1'),('dimension',PREFIX+'dim.station.v1'),('reject',PREFIX+'dq.reject.v1')]: route(result,kind,topic)
    env.execute('bike-rt-b-clean-v1')

if __name__=='__main__': main()
