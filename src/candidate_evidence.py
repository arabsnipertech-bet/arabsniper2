"""Pure recording-only observation flags for V7 candidates.

These helpers only *describe* already-computed candidate features so the
prospective export and the noon board can record them for later study.
They never feed back into selection: no V7 weight, Triad threshold, tier
criterion, market or choice rule reads them.
"""
import math

# Rise bases in priority order: on a tie the earliest basis is reported.
RISE_BASES = ('opening_delta_pct', 'net_delta_pct', 'delta_pct')
MOVEMENT_FIELDS = ('delta_pct', 'net_delta_pct', 'opening_delta_pct',
                   'paired_books', 'agreeing_books', 'persistence')


def _number(value):
    """Finite float for real numeric input, else None (bool is not numeric)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    value = float(value)
    return value if math.isfinite(value) else None


def observation_flags(features):
    """Observation flags from a candidate ``features`` mapping.

    ``aggio_over_8`` is True only when ``margin_pct`` is strictly above 8;
    ``quota_salita_forte`` is True when the strongest available rise
    (max of opening/net/last-leg delta_pct) is at least 4.  Missing input
    yields None flags/values, never a guessed False/0.
    """
    features = features if isinstance(features, dict) else {}
    margin = _number(features.get('margin_pct'))
    rises = [(basis, _number(features.get(basis))) for basis in RISE_BASES]
    rises = [(basis, value) for basis, value in rises if value is not None]
    if rises:
        basis, rise = max(rises, key=lambda item: item[1])
    else:
        basis, rise = None, None
    return {
        'aggio_over_8': (margin > 8) if margin is not None else None,
        'quota_salita_forte': (rise >= 4) if rise is not None else None,
        'rise_pct': rise,
        'rise_basis': basis,
        'margin_pct': margin,
    }


def oci_band(features):
    """OCI band copied from features, or derived from oci with the same
    cut-offs the policy audit already uses; None when oci is absent."""
    features = features if isinstance(features, dict) else {}
    band = features.get('oci_band')
    if isinstance(band, str) and band:
        return band
    oci = _number(features.get('oci'))
    if oci is None:
        return None
    return ('positive_40_plus' if oci >= 40 else
            'negative_40_plus' if oci <= -40 else 'neutral')


def movement_fields(features):
    """Movement evidence copied verbatim from features (None when absent)."""
    features = features if isinstance(features, dict) else {}
    fields = {name: _number(features.get(name)) for name in MOVEMENT_FIELDS}
    for name in ('paired_books', 'agreeing_books'):
        if isinstance(features.get(name), int) and not isinstance(features.get(name), bool):
            fields[name] = features[name]
    fields['oci_band'] = oci_band(features)
    reversal = features.get('reversal')
    fields['reversal'] = reversal if isinstance(reversal, bool) else None
    return fields
