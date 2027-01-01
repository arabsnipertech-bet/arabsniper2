"""Small private watchlists from Gold publications, frozen at kickoff."""
import json
from v7_probability import stamp
from v7_ranked import POLICY


def update_watch(previous, matches, published_at):
    out = dict(previous)
    for match in matches:
        f = match.get('fixture') or {}
        v = ((match.get('multimarket') or {}).get('matrix') or {}).get('v7') or {}
        fid = str(f.get('fixture_id') or '')
        ko, captured = stamp(v.get('kickoff')), stamp(v.get('captured_at'))
        if (not fid.isdecimal() or not ko or not captured or not captured <= published_at < ko
                or v.get('ranked_policy') != POLICY or v.get('status') != 'published'
                or str(v.get('fixture_id')) != fid or stamp(f.get('kickoff')) != ko):
            continue
        old = out.get(fid, {})
        if old.get('captured_at') and stamp(old['captured_at']) > captured:
            continue
        group = v.get('home_price_group')
        if group and f.get('status_short') in ('NS','TBD'):
            out[fid] = {**group, 'fixture_id':fid, 'kickoff':v['kickoff'], 'captured_at':v['captured_at'],
                        'snapshot_sha256':v.get('sha256')}
        else:
            out.pop(fid, None)
    return out


PRIMARY_SPECS = [
    ({'kind':'total','period':'ht','side':'over','line':1.5}, 'Over 1,5 PT'),
    ({'kind':'total','period':'ft','side':'over','line':3.5}, 'Over 3,5 FT'),
    ({'kind':'btts','period':'ht','side':'yes'}, 'GG PT'),
    ({'kind':'result','period':'ft','side':'2'}, '2 FT'),
    ({'kind':'total','period':'ht','side':'over','line':2.5}, 'Over 2,5 PT'),
    ({'kind':'total','period':'ft','side':'over','line':2.5}, 'Over 2,5 FT'),
]


def proximity_watch(matches, now):
    result = {}
    for match in matches:
        f = match.get('fixture') or {}
        v = ((match.get('multimarket') or {}).get('matrix') or {}).get('v7') or {}
        fid = str(f.get('fixture_id') or '')
        ko = stamp(f.get('kickoff'))
        # A fixture retained with partial/no Triade prices must still be
        # watched near kickoff so its primary quotes can be recovered.
        # A published snapshot from another policy/kickoff is not trusted.
        published = (v.get('status') == 'published' and stamp(v.get('kickoff')) == ko
                     and str(v.get('fixture_id')) == fid and v.get('ranked_policy') == POLICY)
        if (not fid.isdecimal() or not ko or ko <= now or f.get('status_short') not in ('NS','TBD')
                or (v and not published)):
            continue
        if not published:
            v = {}
        prices = []
        priority = False
        for role, pick in (v.get('triad') or {}).items():
            if not pick or pick.get('tier') == 'NO_BET':
                continue
            priority |= pick.get('tier') in ('GOLD', 'PLATINUM')
            for item in [pick, *(pick.get('alternatives') or [])]:
                key = item.get('market_id')
                rec = (v.get('markets') or {}).get(key) or {}
                q = item.get('quote') or rec.get('quote') or {}
                prob = item.get('probability', rec.get('calibrated'))
                if not key or not q.get('bookmaker_id') or not isinstance(prob, (int,float)) or not 0 < prob < 1:
                    continue
                spec = json.loads(key)
                if spec.get('kind') not in ('result','total','asian_total','btts'):
                    continue
                field = (((item.get('choice_explanation') or {}).get('independent_tracks') or {}).get('field') or {}).get('probability')
                prices.append(dict(field=field, role=role, market=key, spec=spec, book=str(q['bookmaker_id']),
                                   bet=q.get('bet_id'), probability=prob, label=item.get('label') or rec.get('label') or key))
        from v7_ranked import compatible_events
        markets = v.get('markets') or {}
        initial = {role: dict(market=x['market_id'], label=x.get('label'), odd=x.get('odd'), tier=x.get('tier'))
                   for role, x in (v.get('triad') or {}).items() if x and x.get('market_id')}
        known = {(p['role'], p['market']) for p in prices}
        # Only candidates that passed V7 scope and coherence filters.
        for key, rec in markets.items():
            for role, rank in (rec.get('triad_rank') or {}).items():
                if (role,key) in known or rank.get('event') != key:
                    continue
                q = rec.get('quote') or {}
                spec = json.loads(key)
                if (spec.get('kind') not in ('total','asian_total','result','btts') or not q.get('bookmaker_id')
                        or not rank.get('probability')):
                    continue
                prices.append(dict(role=role, market=key, spec=spec, book=str(q['bookmaker_id']),
                                   bet=q.get('bet_id'), probability=rank['probability'], label=rec.get('label') or key))
        # Primary markets are watched even when the Triade has no usable
        # price for them (or no Triade at all). book='*' asks the worker to
        # discover a complete same-book pair from the fresh odds response;
        # probability/field may be absent and then only the Interceptor
        # price proofs can speak, never an invented Campo value.
        watched_markets = {p['market'] for p in prices}
        for spec, label in PRIMARY_SPECS:
            key = json.dumps(spec, sort_keys=True, separators=(',', ':'))
            if key in watched_markets:
                continue
            rec = markets.get(key) or {}
            q = rec.get('quote') or {}
            prob = rec.get('calibrated', rec.get('statistics'))
            prices.append(dict(field=rec.get('statistics') if rec.get('supported') else None, role='recommended_alternative',
                               market=key, spec=spec,
                               book=str(q['bookmaker_id']) if q.get('bookmaker_id') else '*',
                               bet=q.get('bet_id'),
                               probability=prob if isinstance(prob, (int, float)) and 0 < prob < 1 else None,
                               label=rec.get('label') or label, primary_watch=True))
        # Sessione giornaliera: the proximity Worker re-judges with the
        # same rules as Fast, so it needs every binary market quote, not
        # only Triad/primary ones. book='*' discovers a same-book pair.
        from session_policy import ft_means_total, is_binary, pt_means_total
        watched_markets = {p['market'] for p in prices}
        for key, rec in markets.items():
            if key in watched_markets:
                continue
            try:
                spec = json.loads(key)
            except Exception:
                continue
            if not is_binary(spec) or spec.get('kind') not in ('result', 'total', 'btts'):
                continue
            q = rec.get('quote') or {}
            prob = rec.get('calibrated', rec.get('statistics'))
            prices.append(dict(field=rec.get('statistics') if rec.get('supported') else None,
                               role='recommended_alternative', market=key, spec=spec,
                               book=str(q['bookmaker_id']) if q.get('bookmaker_id') else '*',
                               bet=q.get('bet_id'),
                               probability=prob if isinstance(prob, (int, float)) and 0 < prob < 1 else None,
                               label=rec.get('label') or key, session_watch=True))
        field_context=(v.get('decision_paths') or {}).get('field') or {}
        pt_context=field_context.get('pt_volatility')
        session=(v.get('decision_paths') or {}).get('session') or {}
        priority = priority or session.get('level') in ('GOLD', 'PLATINUM')
        fav_vulnerable=any(
            rec.get('niche_id')=='fav_home_pt_vulnerable' or any(
                isinstance(fac,dict) and fac.get('id')=='vulnerable_favorite'
                for fac in rec.get('factors_triggered') or [])
            for rec in markets.values())
        keys = sorted({p['market'] for p in prices})
        for p in prices:
            rec = markets.get(p['market']) or {}
            proof = rec.get('selected_qualification') or {}
            margin = proof.get('pattern_hit_margin_pp') or 0
            sample = proof.get('pattern_sample_n') or 0
            steam=any(((rank.get('two_engines') or {}).get('steam_confirmed')) for rank in (rec.get('triad_rank') or {}).values())
            p.update(pt_volatility=pt_context, steam=bool(steam), history_support=margin * sample / (sample + 20), field=rec.get('statistics') if rec.get('supported') and rec.get('statistics') is not None else p.get('field') if rec.get('supported') else None,
                     conflict=bool(rec.get('opposite_conflict_flag')), index=keys.index(p['market']),
                     excluded=[i for i,k in enumerate(keys) if k == p['market'] or not compatible_events(tuple(sorted((k,p['market']))))])
        if prices:
            result[fid] = dict(kickoff=f['kickoff'], priority=priority, prices=prices,
                               favorite_gap=bool((v.get('decision_paths') or {}).get('favorite_gap')),
                               fav_vulnerable=bool(fav_vulnerable), pt_volatility=pt_context,
                               pt_means_total=pt_means_total(v.get('means')),
                               lambda_pt=field_context.get('lambda_pt'),
                               lambda_st=field_context.get('lambda_st'),
                               lambda_ft=field_context.get('lambda_ft'),
                               ft_means_total=ft_means_total(v.get('means')),
                               lambda_home=field_context.get('lambda_home'),
                               lambda_away=field_context.get('lambda_away'),
                               competition_type=f.get('league_type'),
                               round=f.get('round'),
                               field_verdict=field_context.get('verdict'),
                               session_level=session.get('level'),
                               initial=initial, captured=v.get('captured_at'), version=2)
    return result


def publish_watch(s3, bucket, day, now):
    if not day.get('date'):
        return
    matches = day.get('matches') or []
    snapshots = [((m.get('multimarket') or {}).get('matrix') or {}).get('v7') for m in matches]
    published = [v for v in snapshots if isinstance(v, dict) and v.get('ranked_policy') == POLICY and v.get('sha256')]
    if published:
        def counts(v):
            return {r: 1 + len(p.get('alternatives') or []) if p and p.get('market_id') else 0
                    for r,p in (v.get('triad') or {}).items()}
        sample = max(published, key=lambda v: sum(counts(v).values()))
        print('GOLD_RANKED_PUBLICATION', json.dumps(dict(day=day['date'],fixtures=len(published),
              fixture_id=sample.get('fixture_id'),forecast_sha256=sample['sha256'],captured_at=sample.get('captured_at'),
              role_counts=counts(sample))),flush=True)
    try:
        prices = proximity_watch(matches, now)
        s3.put_object(Bucket=bucket, Key='prematch/watch/' + day['date'] + '.json',
                      Body=json.dumps(prices, separators=(',',':')).encode(), ContentType='application/json',
                      CacheControl='private, no-store')
    except Exception as error:
        print('PROXIMITY_WATCH_FAILED', type(error).__name__, flush=True)
    if not published:
        return
    key = 'gold-live/watch/' + day['date'] + '.json'
    for attempt in range(3):
        try:
            old = s3.get_object(Bucket=bucket, Key=key)
            previous = json.load(old['Body'])
            guard = {'IfMatch': old['ETag']}
        except Exception as error:
            if getattr(error, 'response', {}).get('Error', {}).get('Code') not in ('NoSuchKey','404'):
                raise
            previous, guard = {}, {'IfNoneMatch':'*'}
        updated = update_watch(previous, matches, now)
        if updated == previous:
            return
        try:
            s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(updated, separators=(',',':')).encode(),
                          ContentType='application/json', CacheControl='private, no-store', **guard)
            return
        except Exception as error:
            if attempt == 2 or getattr(error, 'response', {}).get('Error', {}).get('Code') not in ('PreconditionFailed','412','ConditionalRequestConflict'):
                raise
