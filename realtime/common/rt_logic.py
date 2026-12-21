"""Pure GBFS normalization; no Flink dependency."""
import json, math


def decode(raw):
    try:
        e=json.loads(raw)
        assert isinstance(e,dict)
        assert e['schema_version']==1 and e['feed'] in ('station_information','station_status')
        assert isinstance(e['station_id'],str) and 0<len(e['station_id'])<=128
        assert isinstance(e['event_id'],str) and len(e['event_id'])==64
        assert isinstance(e['feed_updated_at'],int) and isinstance(e['collected_at_ms'],int)
        assert 0<e['feed_updated_at']*1000<=e['collected_at_ms']+60000
        p=json.loads(e['payload_json'])
        assert isinstance(p,dict) and str(p['station_id']).strip()==e['station_id']
        return e,p,None
    except (ValueError,TypeError,KeyError,AssertionError,AttributeError) as ex:
        return None,None,'invalid_envelope:'+type(ex).__name__


def count(p,k):
    x=p[k]
    if type(x) is not int or x<0 or x>100000:
        raise ValueError(k)
    return x


def flag(p,k):
    x=p[k]
    if x not in (0,1,False,True): raise ValueError(k)
    return bool(x)


def metadata(p):
    cap=count(p,'capacity')
    lat,lon=float(p['lat']),float(p['lon'])
    if not (-90<=lat<=90 and -180<=lon<=180): raise ValueError('coordinates')
    return dict(name=str(p.get('name') or '')[:255],region_id=str(p.get('region_id') or 'UNKNOWN')[:128],capacity=cap,latitude=lat,longitude=lon)


def status(e,p,dim,previous):
    bikes,docks=count(p,'num_bikes_available'),count(p,'num_docks_available')
    installed,renting,returning=(flag(p,k) for k in ('is_installed','is_renting','is_returning'))
    t=e['feed_updated_at']*1000
    last=p.get('last_reported')
    if type(last) is not int or last<=0 or last*1000>t+60000: last=None
    age=None if last is None else max(0,(t-last*1000)//1000)
    active=installed and renting and returning
    stale=age is None or age>900
    usable=bikes+docks
    ratio=bikes/usable if usable else None
    risk=('OFFLINE' if not active else 'STALE' if stale else 'NO_USABLE_CAPACITY' if not usable else 'EMPTY' if bikes==0 else 'FULL' if docks==0 else 'LOW' if ratio<=.15 else 'HIGH' if ratio>=.85 else 'NORMAL')
    gap=None if previous is None else (t-previous['event_ms'])//1000
    delta=bikes-previous['bikes'] if gap is not None and 0<gap<=600 else None
    return dict(kind='status',event_id=e['event_id'],station_id=e['station_id'],event_ms=t,collected_ms=e['collected_at_ms'],report_age_s=age,bikes=bikes,docks=docks,installed=installed,renting=renting,returning=returning,active=active,stale=stale,ratio=ratio,risk=risk,delta_bikes=delta,metadata_known=dim is not None,**(dim or dict(name=None,region_id='UNKNOWN',capacity=None,latitude=None,longitude=None)))
