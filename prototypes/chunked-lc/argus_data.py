"""Synthetic Argus-like light curves.

Every night an object is up for 3-9 hours. Four nights a month (the 1st, 8th,
15th and 22nd) are taken at 1 s cadence, the rest at 60 s. Exposure-level
values (zero point, seeing, sky) are shared by every object in an exposure and
drift through the night with noise; fluxes carry Poisson-like noise, so the
noise bits are as incompressible as real data's.
"""

import numpy as np

from lcchunk import Series

SERIES = Series("phot", [
    ("jd", "f8", "delta"),
    ("flux", "f4", "raw"),
    ("flux_err", "f4", "raw"),
    ("zp", "f4", "raw"),
    ("airmass", "f4", "delta"),
    ("fwhm", "f4", "raw"),
    ("sky", "f4", "raw"),
    ("flags", "i4", "raw"),
    ("exposure_id", "i8", "delta"),
    ("band", "str", "raw"),
])
FAST_NIGHTS = {0, 7, 14, 21}
JD0 = 2461000.5


def exposures(months):
    """Every exposure: (jd, night, exposure_id, zp, fwhm, sky), 10 hours a night."""
    jds, nights, zps, fwhms, skies = [], [], [], [], []
    rng = np.random.default_rng(1)
    for night in range(30 * months):
        cadence = 1.0 if night % 30 in FAST_NIGHTS else 60.0
        n = int(10 * 3600 / cadence)
        t = np.arange(n) * cadence
        jds.append(JD0 + night + 0.05 + (t + rng.normal(0, 0.002, n)) / 86400)
        nights.append(np.full(n, night))
        phase = t / 36000
        zps.append(25.0 + 0.08 * np.sin(2 * np.pi * phase) + rng.normal(0, 0.004, n))
        fwhms.append(2.4 + 0.4 * np.sin(np.pi * phase + night) + rng.normal(0, 0.05, n))
        skies.append(120 + 40 * np.cos(np.pi * phase) + rng.normal(0, 1.5, n))
    jd = np.concatenate(jds)
    return {"jd": jd, "night": np.concatenate(nights), "exposure_id": np.arange(len(jd), dtype=np.int64) + 10**9,
            "zp": np.concatenate(zps).astype(np.float32), "fwhm": np.concatenate(fwhms).astype(np.float32),
            "sky": np.concatenate(skies).astype(np.float32)}


def light_curve(exp, seed):
    """One object's points over the exposures it is up for."""
    rng = np.random.default_rng(seed)
    nights = exp["night"].max() + 1
    up_start = rng.uniform(0, 4, nights)  # hours after the night's first exposure
    up_len = rng.uniform(3, 9, nights)
    hours = (exp["jd"] - (JD0 + exp["night"] + 0.05)) * 24
    keep = (hours >= up_start[exp["night"]]) & (hours < up_start[exp["night"]] + up_len[exp["night"]])
    jd = exp["jd"][keep]
    mag = rng.uniform(10, 16)
    m = np.full(len(jd), mag)
    if rng.random() < 0.3:
        m += rng.uniform(0.05, 0.5) * np.sin(2 * np.pi * jd / rng.uniform(0.1, 10) + rng.uniform(0, 6.3))
    zp = exp["zp"][keep]
    flux_true = 10 ** (-0.4 * (m - zp)) * 1e3
    err = np.sqrt(flux_true + 25 * exp["sky"][keep]).astype(np.float32)
    flux = (flux_true + rng.normal(0, 1, len(jd)) * err).astype(np.float32)
    hour_angle = (hours[keep] - 5) / 12 * np.pi
    dec = rng.uniform(-0.5, 0.9)
    alt = np.sin(0.6) * np.sin(dec) + np.cos(0.6) * np.cos(dec) * np.cos(hour_angle)
    airmass = (1 / np.clip(alt, 0.15, 1)).astype(np.float32)
    flags = np.where(rng.random(len(jd)) < 0.01, rng.integers(1, 64, len(jd)), 0).astype(np.int32)
    cols = {
        "jd": jd, "flux": flux, "flux_err": err, "zp": zp, "airmass": airmass,
        "fwhm": exp["fwhm"][keep], "sky": exp["sky"][keep], "flags": flags,
        "exposure_id": exp["exposure_id"][keep], "band": np.full(len(jd), "g", dtype=object),
    }
    return {k: (v, None) for k, v in cols.items()}
