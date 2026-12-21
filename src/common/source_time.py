"""Source timestamp contract: New York wall time with optional verified offset."""
from pyspark.sql import functions as F

# Explicit offsets must describe the New York wall time, not an unrelated zone.
# Fractions up to six digits are supported by Spark TIMESTAMP microseconds.
PATTERNS = ('yyyy-MM-dd HH:mm:ss.SSSSSSXXX','yyyy-MM-dd HH:mm:ssXXX',
            'yyyy-MM-dd HH:mm:ss.SSSSSS','yyyy-MM-dd HH:mm:ss')


def parsed_source(column):
    text=F.regexp_replace(F.trim(F.col(column)),'T',' ')
    return F.coalesce(*(F.try_to_timestamp(text,F.lit(fmt)) for fmt in PATTERNS))


def validate_source_times(ods_df, month):
    if ods_df.sparkSession.conf.get('spark.sql.session.timeZone') != 'America/New_York':
        raise ValueError('Expected New York source timezone')
    for column in ('started_at','ended_at'):
        text=F.regexp_replace(F.trim(F.col(column)),'T',' ')
        wall=F.substring(text,1,19)
        offset=F.regexp_extract(text,r'([+-][0-9]{2}:[0-9]{2})$',1)
        parsed=parsed_source(column); epoch=parsed.cast('long'); fmt='yyyy-MM-dd HH:mm:ss'
        shape=text.rlike(r'^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?([+-][0-9]{2}:[0-9]{2})?$')
        ambiguous=(F.date_format(F.timestamp_seconds(epoch+3600),fmt)==wall)|(F.date_format(F.timestamp_seconds(epoch-3600),fmt)==wall)
        invalid=(~shape)|parsed.isNull()|(F.date_format(parsed,fmt)!=wall)|F.when(offset!='',F.date_format(parsed,'XXX')!=offset).otherwise(ambiguous)
        if ods_df.where(invalid).limit(1).count():
            raise ValueError(f'Ambiguous, nonexistent or invalid New York source time in {month}/{column}; require a verified New York offset for repeated hours')
