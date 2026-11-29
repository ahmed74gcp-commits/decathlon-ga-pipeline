"""Beam batch job: GA360 Avro (GCS) -> silver events (BigQuery).
Mirrors ops_ga.sp_load_silver rules, except DATE_MISMATCH (needs shard context)."""
import argparse, hashlib, json, os
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

import apache_beam as beam
from apache_beam import pvalue
from apache_beam.io.avroio import ReadFromAvro
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions

VALID_TYPES = {'PAGE', 'EVENT', 'TRANSACTION', 'ITEM', 'SOCIAL', 'APPVIEW', 'EXCEPTION'}
ACTIONS = {'0': 'none', '1': 'click_product_list', '2': 'product_detail_view', '3': 'add_to_cart',
           '4': 'remove_from_cart', '5': 'checkout', '6': 'purchase', '7': 'refund', '8': 'checkout_option'}
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
TS_FMT = '%Y-%m-%d %H:%M:%S.%f UTC'
CENT = Decimal('0.01')


def clean_dim(x):
    if x is None:
        return 'Unknown'
    t = x.strip()
    if t == '' or t.lower() in ('(not set)', 'not available in demo dataset'):
        return 'Unknown'
    return t


def usd(micros):
    """Mirror BigQuery ROUND(SAFE_DIVIDE(micros, 1e6), 2): round the binary double half away from zero."""
    if micros is None:
        return None
    return str(Decimal(micros / 1000000).quantize(CENT, rounding=ROUND_HALF_UP))


def parse_date(d):
    try:
        return datetime.strptime(d, '%Y%m%d').date()
    except (TypeError, ValueError):
        return None


class FlattenSession(beam.DoFn):
    def __init__(self, load_ts):
        self.load_ts = load_ts
        self.hits_seen = Metrics.counter('ga', 'hits_seen')
        self.rejected = Metrics.counter('ga', 'rejected')

    def process(self, s):
        d = parse_date(s.get('date'))
        traffic = s.get('trafficSource') or {}
        device = s.get('device') or {}
        geo = s.get('geoNetwork') or {}
        for h in s.get('hits') or []:
            self.hits_seen.inc()
            tx = h.get('transaction') or {}
            page = h.get('page') or {}
            info = h.get('eventInfo') or {}
            ec = h.get('eCommerceAction') or {}
            rev = tx.get('transactionRevenue')

            reason = None
            if s.get('fullVisitorId') is None or s.get('visitId') is None:
                reason = 'NULL_SESSION_KEY'
            elif h.get('hitNumber') is None:
                reason = 'NULL_HIT_NUMBER'
            elif d is None:
                reason = 'BAD_DATE'
            elif h.get('type') not in VALID_TYPES:
                reason = 'UNKNOWN_EVENT_TYPE'
            elif rev is not None and rev < 0:
                reason = 'NEGATIVE_REVENUE'

            if reason:
                self.rejected.inc()
                yield pvalue.TaggedOutput('rejected', {
                    'reject_reason': reason, 'full_visitor_id': s.get('fullVisitorId'),
                    'visit_id': s.get('visitId'), 'hit_number': h.get('hitNumber'),
                    'event_type': h.get('type'), 'raw_date': s.get('date'), 'load_ts': self.load_ts})
                continue

            vid, vstart, t_ms = s['fullVisitorId'], s.get('visitStartTime'), h.get('time')
            event_ts = None
            if vstart is not None and t_ms is not None:
                event_ts = (EPOCH + timedelta(seconds=vstart, milliseconds=t_ms)).strftime(TS_FMT)
            action_type = ec.get('action_type')

            yield {
                'event_id': hashlib.md5(f"{vid}_{s['visitId']}_{h['hitNumber']}".encode()).hexdigest(),
                'event_date': d.isoformat(),
                'event_ts': event_ts,
                'session_id': f"{vid}_{s['visitId']}",
                'full_visitor_id': vid,
                'visit_id': s['visitId'],
                'hit_number': h['hitNumber'],
                'event_type': h['type'],
                'channel_grouping': clean_dim(s.get('channelGrouping')),
                'traffic_source': clean_dim(traffic.get('source')),
                'traffic_medium': clean_dim(traffic.get('medium')),
                'device_category': clean_dim(device.get('deviceCategory')),
                'browser': clean_dim(device.get('browser')),
                'operating_system': clean_dim(device.get('operatingSystem')),
                'country': clean_dim(geo.get('country')),
                'region': clean_dim(geo.get('region')),
                'city': clean_dim(geo.get('city')),
                'page_path': page.get('pagePath'),
                'event_category': info.get('eventCategory'),
                'event_action': info.get('eventAction'),
                'event_label': info.get('eventLabel'),
                'is_interaction': h.get('isInteraction'),
                'ecommerce_action': ACTIONS.get(action_type if action_type is not None else '0', 'other'),
                'is_purchase': action_type == '6',
                'transaction_id': tx.get('transactionId'),
                'transaction_revenue_usd': usd(rev),
                'products': [{
                    'product_sku': p.get('productSKU'), 'product_name': p.get('v2ProductName'),
                    'product_category': p.get('v2ProductCategory'), 'price_usd': usd(p.get('productPrice')),
                    'quantity': p.get('productQuantity')} for p in (h.get('product') or [])],
                'source_shard': 'ga_sessions_' + s['date'],
                'load_ts': self.load_ts,
                'transaction_tax_usd': usd(tx.get('transactionTax')),
                'transaction_shipping_usd': usd(tx.get('transactionShipping')),
            }


class KeepFirst(beam.DoFn):
    """Same as QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts) = 1."""
    def __init__(self):
        self.dups = Metrics.counter('ga', 'duplicates')
        self.loaded = Metrics.counter('ga', 'loaded')

    def process(self, kv):
        key, rows = kv
        rows = sorted(rows, key=lambda r: r['event_ts'] or '')
        self.loaded.inc()
        yield rows[0]
        for extra in rows[1:]:
            self.dups.inc()
            yield pvalue.TaggedOutput('dups', {'reject_reason': 'DUPLICATE_EVENT_ID', 'event_id': key,
                                               'event_ts': extra['event_ts']})


def F(name, typ, mode='NULLABLE', fields=None):
    d = {'name': name, 'type': typ, 'mode': mode}
    if fields:
        d['fields'] = fields
    return d


SCHEMA = {'fields': [
    F('event_id', 'STRING'), F('event_date', 'DATE'), F('event_ts', 'TIMESTAMP'), F('session_id', 'STRING'),
    F('full_visitor_id', 'STRING'), F('visit_id', 'INTEGER'), F('hit_number', 'INTEGER'), F('event_type', 'STRING'),
    F('channel_grouping', 'STRING'), F('traffic_source', 'STRING'), F('traffic_medium', 'STRING'),
    F('device_category', 'STRING'), F('browser', 'STRING'), F('operating_system', 'STRING'),
    F('country', 'STRING'), F('region', 'STRING'), F('city', 'STRING'), F('page_path', 'STRING'),
    F('event_category', 'STRING'), F('event_action', 'STRING'), F('event_label', 'STRING'),
    F('is_interaction', 'BOOLEAN'), F('ecommerce_action', 'STRING'), F('is_purchase', 'BOOLEAN'),
    F('transaction_id', 'STRING'), F('transaction_revenue_usd', 'NUMERIC'),
    F('products', 'RECORD', 'REPEATED', [
        F('product_sku', 'STRING'), F('product_name', 'STRING'), F('product_category', 'STRING'),
        F('price_usd', 'NUMERIC'), F('quantity', 'INTEGER')]),
    F('source_shard', 'STRING'), F('load_ts', 'TIMESTAMP'),
    F('transaction_tax_usd', 'NUMERIC'), F('transaction_shipping_usd', 'NUMERIC')]}


def summarize(local_output):
    path = local_output.rstrip('/') + '/silver.jsonl'
    rows = [json.loads(line) for line in open(path, encoding='utf-8')]
    rev = [r for r in rows if r['transaction_revenue_usd'] and Decimal(r['transaction_revenue_usd']) > 0]

    def total(k):
        return sum((Decimal(r[k] or '0') for r in rev), Decimal('0'))
    print('--- local summary ---')
    print('rows', len(rows), '| sessions', len({r['session_id'] for r in rows}),
          '| pageviews', sum(1 for r in rows if r['event_type'] == 'PAGE'))
    print('orders', len(rev), '| distinct_order_ids', len({r['transaction_id'] for r in rev}))
    print('revenue', total('transaction_revenue_usd'), '| tax', total('transaction_tax_usd'),
          '| shipping', total('transaction_shipping_usd'))


def run():
    ap = argparse.ArgumentParser()
    ap.add_argument('--input', required=True)
    ap.add_argument('--dead_letter', required=True)
    ap.add_argument('--output_table')
    ap.add_argument('--local_output')
    args, beam_args = ap.parse_known_args()
    load_ts = datetime.now(timezone.utc).strftime(TS_FMT)

    p = beam.Pipeline(options=PipelineOptions(beam_args))
    flat = (p | 'ReadAvro' >> ReadFromAvro(args.input)
              | 'Flatten' >> beam.ParDo(FlattenSession(load_ts)).with_outputs('rejected', main='ok'))
    dedup = (flat.ok | 'KeyByEvent' >> beam.Map(lambda r: (r['event_id'], r))
                     | 'Group' >> beam.GroupByKey()
                     | 'KeepFirst' >> beam.ParDo(KeepFirst()).with_outputs('dups', main='kept'))

    if args.local_output:
        os.makedirs(args.local_output, exist_ok=True)
        (dedup.kept | 'ToJson' >> beam.Map(json.dumps)
                    | 'WriteLocal' >> beam.io.WriteToText(args.local_output.rstrip('/') + '/silver',
                                                         file_name_suffix='.jsonl', shard_name_template=''))
    else:
        dedup.kept | 'WriteBQ' >> beam.io.WriteToBigQuery(
            args.output_table, schema=SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            method='FILE_LOADS')

    ((flat.rejected, dedup.dups) | 'MergeBad' >> beam.Flatten()
                                 | 'BadToJson' >> beam.Map(json.dumps)
                                 | 'WriteDeadLetter' >> beam.io.WriteToText(args.dead_letter,
                                                                          file_name_suffix='.jsonl'))

    result = p.run()
    result.wait_until_finish()
    try:
        for c in result.metrics().query()['counters']:
            print('counter', c.key.metric.name, c.committed if c.committed is not None else c.attempted)
    except Exception as e:
        print('could not read counters:', e)
    if args.local_output:
        summarize(args.local_output)


if __name__ == '__main__':
    run()