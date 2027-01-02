import React, { useId, useMemo, useRef, useState, useEffect } from 'react';
import { Card, CardContent } from './ui/card';
import { Dialog, DialogContent, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { Maximize2, Info } from 'lucide-react';
import { fetchVillarFit, VillarFit } from '@/lib/api';
import { villarCurves, VillarCurve } from '@/lib/villar';

// Band colors matching other plots
const BAND_COLORS: Record<string, string> = {
    g: '#38b000ea',
    r: '#ef233be7',
    i: '#fcc049e3',
    z: '#dd900be3',
    u: '#dd15b2e3',
    y: '#25a2c2e3',
    default: '#7a7a7cdc',
};
function toColor(band?: string) {
    if (!band) return BAND_COLORS.default;
    const k = String(band).toLowerCase();
    return BAND_COLORS[k] ?? BAND_COLORS.default;
}

type Detection = { jd?: number; magpsf?: number | undefined; sigmapsf?: number | undefined; diffmaglim?: number; band?: string; source?: 'candidate' | 'fphist' | 'survey_match' | 'main' | 'stack', snr_psf?: number | undefined, snr?: number | undefined, objectId?: string | null, cadence?: number };

type TnsPoint = {
    jd?: number;
    mag?: number | null;
    mag_err?: number | null;
    lim_mag?: number | null;
    filter?: string | null;
    instrument?: string | null;
    survey?: string | null;
    reporting_group?: string | null;
};

type TnsSeriesPoint = { t: number; mag: number; sigma: number; band: string; origin: string };

type LightcurveData = {
    objectId?: string | null;
    tns_photometry?: { name?: string; photometry?: TnsPoint[] } | null;
    prv_candidates?: Detection[];
    fp_hists?: Detection[];
    stack_candidates?: Detection[];
    stack_fp_hists?: Detection[];
    prv_nondetections?: Detection[];
    survey_matches?: Record<string, {
        objectId?: string | null;
        prv_candidates?: Detection[] | null;
        fp_hists?: Detection[] | null;
        prv_nondetections?: Detection[] | null;
    }>;
};

function jd2mjd(jd: number) {
    return jd - 2400000.5;
}

function stackOrigin(d: Detection) {
    return d.source === 'stack' && d.cadence ? `${d.cadence / 86400}-day stack` : undefined;
}

/** Hollow for a stack, filled for a single image. */
function markerStyle(source: Detection['source'], color: string) {
    return source === 'stack' ? { fill: 'none', stroke: color, strokeWidth: 1.5 } : { fill: color };
}

function tnsBand(filter?: string | null) {
    return (filter ?? '').split('-')[0].trim().toLowerCase() || 'unknown';
}

function tnsOrigin(name: string | undefined, p: TnsPoint) {
    const by = [p.survey ?? p.reporting_group, p.instrument].filter(Boolean).join(' ');
    return `TNS ${name ?? ''}${by ? ` (${by})` : ''}`;
}

function LightcurveInternal({ data, fitCurves, setExpandedDialogOpen, setHelpDialogOpen, height }: { data: LightcurveData, fitCurves: VillarCurve[], setExpandedDialogOpen?: (open: boolean) => void | null, setHelpDialogOpen: (open: boolean) => void, height?: string }) {
    // The card and the expanded dialog both render this, and `url(#id)` resolves
    // to the first element with that id in the document.
    const clipId = `lc-plot-${useId().replace(/[^a-zA-Z0-9_-]/g, '')}`;
    const candidates: Detection[] = data?.prv_candidates ?? [];
    const fpHists: Detection[] = data?.fp_hists ?? [];
    const nondets: Detection[] = data?.prv_nondetections ?? [];
    const stackCandidates = data?.stack_candidates;
    const stackFpHists = data?.stack_fp_hists;
    const hasStacks = Boolean(stackCandidates?.length || stackFpHists?.length);
    const survey_matches = data?.survey_matches;
    const [includeSurveyMatches, setIncludeSurveyMatches] = useState(true);
    const [includeForcedPhot, setIncludeForcedPhot] = useState(true);
    const [includeStacks, setIncludeStacks] = useState(true);
    const [includeUpperLimits, setIncludeUpperLimits] = useState(true);
    const [includeFit, setIncludeFit] = useState(true);
    const [includeTns, setIncludeTns] = useState(true);

    const tnsPoints = useMemo(() => data?.tns_photometry?.photometry ?? [], [data?.tns_photometry]);
    const { tnsDetections, tnsLimits } = useMemo(() => {
        const name = data?.tns_photometry?.name;
        const detected: TnsSeriesPoint[] = [];
        const limits: TnsSeriesPoint[] = [];
        if (!includeTns) return { tnsDetections: detected, tnsLimits: limits };
        for (const p of tnsPoints) {
            const t = p.jd != null ? jd2mjd(Number(p.jd)) : NaN;
            if (!Number.isFinite(t)) continue;
            const point = { t, band: tnsBand(p.filter), origin: tnsOrigin(name, p), sigma: Number(p.mag_err ?? NaN) };
            if (p.mag != null && Number.isFinite(p.mag)) {
                detected.push({ ...point, mag: Number(p.mag) });
            } else if (p.lim_mag != null && Number.isFinite(p.lim_mag)) {
                limits.push({ ...point, mag: Number(p.lim_mag) });
            }
        }
        return { tnsDetections: detected, tnsLimits: limits };
    }, [tnsPoints, includeTns, data?.tns_photometry?.name]);

    const nondetsFromFpHists = useMemo(() => {
        if (!includeForcedPhot) return [];
        return fpHists.filter(d => d.diffmaglim !== undefined && d.magpsf === undefined);
    }, [fpHists, includeForcedPhot]);

    const stackPoints = useMemo(() => {
        if (!includeStacks) return [];
        return [...(stackCandidates ?? []), ...((includeForcedPhot && stackFpHists) || [])]
            .map(d => ({ ...d, source: 'stack' as const, objectId: data.objectId }));
    }, [stackCandidates, stackFpHists, includeStacks, includeForcedPhot, data?.objectId]);

    // extract survey_match match detections (candidates only)
    const surveyMatchDetections = useMemo(() => {
        if (!survey_matches || !includeSurveyMatches) return [];
        const result: Detection[] = [];
        for (const data of Object.values(survey_matches)) {
            if (data?.prv_candidates) {
                const arr = Array.isArray(data.prv_candidates) ? data.prv_candidates : [];
                for (const d of arr) {
                    result.push({ ...d, objectId: data.objectId });
                }
            }
        }
        return result;
    }, [survey_matches, includeSurveyMatches]);

    const surveyMatchNondetections = useMemo(() => {
        if (!survey_matches || !includeSurveyMatches) return [];
        const result: Detection[] = [];
        for (const data of Object.values(survey_matches)) {
            if (data?.prv_nondetections) {
                const arr = Array.isArray(data.prv_nondetections) ? data.prv_nondetections : [];
                for (const d of arr) {
                    result.push({ ...d, objectId: data.objectId });
                }
            }
        }
        return result;
    }, [survey_matches, includeSurveyMatches]);

    // extract survey_match match forced photometry
    // fp hists contains both detections and non-detections, so we need to split them
    const surveyMatchFpHists = useMemo(() => {
        if (!survey_matches || !includeSurveyMatches || !includeForcedPhot) return [];
        const result: Detection[] = [];
        for (const data of Object.values(survey_matches)) {
            if (data?.fp_hists) {
                const arr = Array.isArray(data.fp_hists) ? data.fp_hists : [];
                for (const d of arr) {
                    if (d.magpsf !== undefined) {
                        result.push({ ...d, objectId: data.objectId });
                    }
                }
            }
        }
        return result;
    }, [survey_matches, includeSurveyMatches, includeForcedPhot]);

    const surveyMatchNondetectionsFromFpHists = useMemo(() => {
        if (!survey_matches || !includeSurveyMatches) return [];
        const result: Detection[] = [];
        for (const data of Object.values(survey_matches)) {
            if (data?.fp_hists) {
                const arr = Array.isArray(data.fp_hists) ? data.fp_hists : [];
                for (const d of arr) {
                    if (d.diffmaglim !== undefined && d.magpsf === undefined) {
                        result.push({ ...d, objectId: data.objectId });
                    }
                }
            }
        }
        return result;
    }, [survey_matches, includeSurveyMatches]);

    // merge detections and non-detections into series grouped by band
    const detections = useMemo(() => {
        let arr: Detection[] = [];
        const candidates_arr = candidates.map(d => ({
            ...d,
            source: 'candidate' as const,
            objectId: data.objectId,
        }));
        const fphists_arr = (includeForcedPhot ? fpHists : []).map(d => ({
            ...d,
            source: 'fphist' as const,
            objectId: data.objectId,
        }));
        const survey_candidates_arr = surveyMatchDetections.map(d => ({
            ...d,
            source: 'survey_match' as const,
        }));
        const survey_fphists_arr = surveyMatchFpHists.map(d => ({
            ...d,
            source: 'survey_match' as const,
        }));
        arr = [...candidates_arr, ...fphists_arr, ...stackPoints, ...survey_candidates_arr, ...survey_fphists_arr] as Detection[];
        return arr
            .map(d => ({
                t: d.jd !== undefined ? jd2mjd(Number(d.jd)) : NaN,
                mag: d.magpsf !== undefined ? Number(d.magpsf) : NaN,
                band: d.band ?? 'unknown',
                sigma: d.sigmapsf !== undefined ? Number(d.sigmapsf) : NaN,
                snr: d.snr_psf !== undefined ? Number(d.snr_psf) : (d.snr !== undefined ? Number(d.snr) : NaN),
                source: d.source,
                objectId: d.objectId,
                origin: stackOrigin(d),
            }))
            .filter(d => Number.isFinite(d.t) && Number.isFinite(d.mag) && d.snr > 3); // filter out invalid and low SNR points
    }, [candidates, fpHists, stackPoints, surveyMatchDetections, surveyMatchFpHists, includeForcedPhot]);

    const nondetectionsSeries = useMemo(() => {
        // Get non-detections from survey_match matches if included
        const allNondets: Detection[] = [
            ...nondets.map(d => ({ ...d, source: 'main' as const, objectId: data.objectId })),
            ...nondetsFromFpHists.map(d => ({ ...d, source: 'fphist' as const, objectId: data.objectId })),
            ...stackPoints.filter(d => d.magpsf === undefined),
            ...surveyMatchNondetections.map(d => ({ ...d, source: 'survey_match' as const })),
            ...surveyMatchNondetectionsFromFpHists.map(d => ({ ...d, source: 'survey_match' as const })),
        ];

        return allNondets
            .map(d => ({
                t: d.jd !== undefined ? jd2mjd(Number(d.jd)) : NaN,
                mag: d.diffmaglim !== undefined ? Number(d.diffmaglim) : NaN,
                band: d.band ?? 'unknown',
                source: d.source,
                objectId: d.objectId,
                origin: stackOrigin(d),
            }))
            .filter(d => Number.isFinite(d.t) && Number.isFinite(d.mag));
    }, [nondets, nondetsFromFpHists, stackPoints, surveyMatchNondetections, surveyMatchNondetectionsFromFpHists]);

    const bands = useMemo(() => {
        const set = new Set<string>();
        detections.forEach(d => set.add(String(d.band).toLowerCase()));
        nondetectionsSeries.forEach(d => set.add(String(d.band).toLowerCase()));
        tnsDetections.forEach(d => set.add(d.band));
        tnsLimits.forEach(d => set.add(d.band));
        return Array.from(set).filter(Boolean);
    }, [detections, nondetectionsSeries, tnsDetections, tnsLimits]);

    // Domains
    const visibleNondets = includeUpperLimits ? [...nondetectionsSeries, ...tnsLimits] : [];
    const finiteSigma = (sigma: number) => (Number.isFinite(sigma) ? sigma : 0);
    const allTimes = [...detections.map(d => d.t), ...tnsDetections.map(d => d.t), ...visibleNondets.map(d => d.t)];
    const allMags = [
        ...detections.map(d => d.mag - d.sigma),
        ...detections.map(d => d.mag + d.sigma),
        ...tnsDetections.map(d => d.mag - finiteSigma(d.sigma)),
        ...tnsDetections.map(d => d.mag + finiteSigma(d.sigma)),
        ...visibleNondets.map(d => d.mag)
    ];
    const tMin = Math.min(...(allTimes.length ? allTimes : [0]));
    const tMax = Math.max(...(allTimes.length ? allTimes : [1]));
    const magMin = Math.min(...(allMags.length ? allMags : [0]));
    const magMax = Math.max(...(allMags.length ? allMags : [1]));

    const padT = Math.max(0.5, (tMax - tMin) * 0.02);
    const padMag = Math.max(0.01, (magMax - magMin) * 0.05);
    const initialDomain = useMemo(() => ({
        x0: tMin - padT,
        x1: tMax + padT,
        y0: magMin - padMag,
        y1: magMax + padMag,
    }), [tMin, tMax, magMin, magMax, padT, padMag]);

    const [domain, setDomain] = useState(initialDomain);
    useEffect(() => setDomain(initialDomain), [initialDomain.x0, initialDomain.x1, initialDomain.y0, initialDomain.y1]);

    const [hiddenBands, setHiddenBands] = useState<Set<string>>(new Set());

    const handleLegendClick = (band: string) => {
        setHiddenBands(prev => {
            const next = new Set(prev);
            if (next.has(band)) {
                next.delete(band);
            } else {
                next.add(band);
            }
            return next;
        });
    };

    const handleLegendDoubleClick = (band: string) => {
        const visibleBands = bands.filter(b => !hiddenBands.has(b));
        if (visibleBands.length === 1 && visibleBands[0] === band) {
            // reset to show all bands
            setHiddenBands(new Set());
        } else {
            // Hide all bands except this one
            setHiddenBands(new Set(bands.filter(b => b !== band)));
        }
    };

    // helper to get band state
    const getBandState = (band: string | undefined) => {
        const bandKey = String(band ?? 'default').toLowerCase();
        const isHidden = hiddenBands.has(bandKey);
        const color = toColor(band);
        return { bandKey, isHidden, color };
    };

    // sizing
    const containerRef = useRef<HTMLDivElement | null>(null);
    const [size, setSize] = useState({ width: 800, height: 360 });
    useEffect(() => {
        const el = containerRef.current;
        if (!el) return;
        const ro = new ResizeObserver(() => {
            const rect = el.getBoundingClientRect();
            setSize({ width: Math.max(320, Math.floor(rect.width)), height: Math.max(240, Math.floor(rect.height || 360)) });
        });
        ro.observe(el);
        const rect = el.getBoundingClientRect();
        setSize({ width: Math.max(320, Math.floor(rect.width)), height: Math.max(240, Math.floor(rect.height || 360)) });
        return () => ro.disconnect();
    }, []);

    // plotting geometry
    const pad = { left: 64, right: 20, top: 20, bottom: 48 };
    const plotW = Math.max(100, size.width - pad.left - pad.right);
    const plotH = Math.max(80, size.height - pad.top - pad.bottom);

    // scaling helpers
    const xToPixel = (t: number) => pad.left + ((t - domain.x0) / (domain.x1 - domain.x0)) * plotW;
    const yToPixel = (mag: number) => pad.top + ((mag - domain.y0) / (domain.y1 - domain.y0)) * plotH; // increasing mag -> downwards
    const pixelToX = (px: number) => domain.x0 + ((px - pad.left) / plotW) * (domain.x1 - domain.x0);
    const pixelToY = (py: number) => domain.y0 + ((py - pad.top) / plotH) * (domain.y1 - domain.y0);

    const fitPath = (curve: VillarCurve) => {
        let d = '';
        let penDown = false;
        for (const pt of curve.points) {
            if (!Number.isFinite(pt.mag)) {
                penDown = false;
                continue;
            }
            d += `${penDown ? 'L' : 'M'}${xToPixel(jd2mjd(pt.jd)).toFixed(1)},${yToPixel(pt.mag).toFixed(1)}`;
            penDown = true;
        }
        return d;
    };

    // ticks
    const xTicks = useMemo(() => {
        const n = Math.min(8, Math.max(3, Math.ceil(plotW / 120)));
        const arr: number[] = [];
        for (let i = 0; i < n; i++) arr.push(domain.x0 + (i / (n - 1)) * (domain.x1 - domain.x0));
        return arr;
    }, [domain, plotW]);
    const yTicks = useMemo(() => {
        // the number of steps should depend on the domain size;
        // we should aim for around 4-6 steps, at "nice" intervals (0.1, 0.2, 0.5, 1, 2, 5, etc)
        const range = domain.y1 - domain.y0;
        const roughStep = range / 5;
        const magnitudeSteps = [0.01, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10];
        let step = magnitudeSteps[0];
        for (const s of magnitudeSteps) {
            if (roughStep <= s) {
                step = s;
                break;
            }
        }
        const arr: number[] = [];
        const start = Math.floor(domain.y0 / step) * step;
        const end = Math.ceil(domain.y1 / step) * step;
        for (let val = start; val <= end; val += step) {
            // reject those that are too close to the domain edges
            if (val > domain.y0 + 1e-6 && val < domain.y1 - 1e-6) {
                arr.push(val);
            }
        }
        return arr.length > 0 ? arr : [domain.y0, domain.y1];
    }, [domain]);

    // interaction: tooltip, drag-zoom
    const [tooltip, setTooltip] = useState<{ visible: boolean; x: number; y: number; mag?: number; t?: number; band?: string; sigma?: number; nondet?: boolean, snr?: number, objectId?: string | null, origin?: string }>(() => ({ visible: false, x: 0, y: 0}));

    const showTooltip = (e: React.MouseEvent<SVGElement>, content: Omit<typeof tooltip, 'visible' | 'x' | 'y'>) => {
        const rect = containerRef.current?.getBoundingClientRect();
        setTooltip({ visible: true, x: rect ? e.clientX - rect.left : e.clientX, y: rect ? e.clientY - rect.top : e.clientY, ...content });
    };

    const dragging = useRef(false);
    const dragStart = useRef<{ x: number; y: number } | null>(null);
    const [selection, setSelection] = useState<{ x: number; y: number; w: number; h: number } | null>(null);
    const selectionCreatedRef = useRef(false);

    const onMouseDown = (e: React.MouseEvent<SVGRectElement>) => {
        const rectEl = (e.currentTarget as SVGRectElement);
        const rect = rectEl.getBoundingClientRect();
        const x = e.clientX - rect.left;
        const y = e.clientY - rect.top;
        dragging.current = true;
        dragStart.current = { x, y };
        // don't create the selection rect yet; only create when movement exceeds threshold
        // disable text selection and touch-action on the chart container while dragging
        try {
            const c = containerRef.current;
            if (c) {
                (c as HTMLElement).style.userSelect = 'none';
                (c as HTMLElement).style.touchAction = 'none';
            }
        } catch (err) {
            console.debug('Lightcurve: unable to update selection styles', err);
        }
        // attach global handlers so drag continues even if cursor leaves the overlay
        selectionCreatedRef.current = false;
        const onWindowMove = (ev: MouseEvent) => {
            if (!dragging.current || !dragStart.current) return;
            const r = rectEl.getBoundingClientRect();
            const mx = ev.clientX - r.left;
            const my = ev.clientY - r.top;
            const dx = Math.abs(mx - dragStart.current!.x);
            const dy = Math.abs(my - dragStart.current!.y);
            const threshold = 6; // pixels before we treat movement as a drag
            const sx = Math.min(dragStart.current.x, mx);
            const sy = Math.min(dragStart.current.y, my);
            const w = Math.abs(mx - dragStart.current.x);
            const h = Math.abs(my - dragStart.current.y);
            if (!selectionCreatedRef.current) {
                if (dx > threshold || dy > threshold) {
                    selectionCreatedRef.current = true;
                    setSelection({ x: sx, y: sy, w, h });
                }
            } else {
                // once created, keep updating even if it shrinks below threshold
                setSelection({ x: sx, y: sy, w, h });
            }
        };

        const onWindowUp = (ev: MouseEvent) => {
            // finalize using the actual mouseup event coordinates to avoid stale selection closure
            if (dragging.current && dragStart.current) {
                const r = rectEl.getBoundingClientRect();
                const mx = ev.clientX - r.left;
                const my = ev.clientY - r.top;
                const sx = Math.min(dragStart.current.x, mx);
                const sy = Math.min(dragStart.current.y, my);
                const w = Math.abs(mx - dragStart.current.x);
                const h = Math.abs(my - dragStart.current.y);
                const threshold = 6;
                if (w > threshold || h > threshold) {
                    const absX0 = pad.left + sx + 0.5;
                    const absX1 = pad.left + sx + w - 0.5;
                    const absY0 = pad.top + sy + 0.5;
                    const absY1 = pad.top + sy + h - 0.5;
                    const x0 = pixelToX(absX0);
                    const x1 = pixelToX(absX1);
                    const y0 = pixelToY(absY0);
                    const y1 = pixelToY(absY1);
                    if (Math.abs(x1 - x0) > 1e-6 && Math.abs(y1 - y0) > 1e-3) {
                        setDomain({ x0: Math.min(x0, x1), x1: Math.max(x0, x1), y0: Math.min(y0, y1), y1: Math.max(y0, y1) });
                    }
                }
            }
            dragging.current = false;
            dragStart.current = null;
            setSelection(null);
            selectionCreatedRef.current = false;
            // restore container selection and touch behavior
            try {
                const c = containerRef.current;
                if (c) {
                    (c as HTMLElement).style.userSelect = '';
                    (c as HTMLElement).style.touchAction = '';
                }
            } catch (err) {
                console.debug('Lightcurve: unable to restore selection styles', err);
            }
            window.removeEventListener('mousemove', onWindowMove);
            window.removeEventListener('mouseup', onWindowUp);
        };

        window.addEventListener('mousemove', onWindowMove);
        window.addEventListener('mouseup', onWindowUp);
    };
    const onMouseMove = (e: React.MouseEvent<SVGRectElement>) => {
        // keep for pointer-based updates when user moves inside the overlay
        const rect = (e.currentTarget as SVGRectElement).getBoundingClientRect();
        const x = e.clientX - rect.left;
        const y = e.clientY - rect.top;
        if (dragging.current && dragStart.current) {
            const dx = Math.abs(x - dragStart.current.x);
            const dy = Math.abs(y - dragStart.current.y);
            const threshold = 6;
            if (!selection && (dx > threshold || dy > threshold)) {
                const sx = Math.min(dragStart.current.x, x);
                const sy = Math.min(dragStart.current.y, y);
                const w = Math.abs(x - dragStart.current.x);
                const h = Math.abs(y - dragStart.current.y);
                setSelection({ x: sx, y: sy, w, h });
            } else if (selection) {
                const sx = Math.min(dragStart.current.x, x);
                const sy = Math.min(dragStart.current.y, y);
                const w = Math.abs(x - dragStart.current.x);
                const h = Math.abs(y - dragStart.current.y);
                setSelection({ x: sx, y: sy, w, h });
            }
        }
    };
    const onMouseUp = () => {
        // noop: finalization handled by window mouseup handler to ensure consistent behavior
    };

    const onDoubleClick = () => {
        setDomain(initialDomain);
    };

    // (no additional helpers needed right now)

    return (
        <div ref={containerRef} style={{ width: '100%', height: height || '36vh', marginBottom: 20, position: 'relative'}}>
            <div className="flex items-center justify-between">
                <div className="flex items-center gap-2">
                    {size.width >= 600 && <div className="text-lg font-semibold">Photometry</div>}
                    <button
                        onClick={() => setHelpDialogOpen(true)}
                        title="Plot information"
                        className="rounded hover:bg-slate-100 dark:hover:bg-slate-700"
                    >
                        <Info className="w-4 h-4 text-gray-500 dark:text-gray-400" />
                    </button>
                </div>
                <div className="flex items-center gap-0.5">
                    <div className="flex items-center gap-2.5 pr-2">
                        {bands.map(b =>
                            <div
                                key={`legend-${b}`}
                                className="flex items-center gap-1 text-xs cursor-pointer select-none"
                                onClick={() => handleLegendClick(b)}
                                onDoubleClick={() => handleLegendDoubleClick(b)}
                                style={{ opacity: hiddenBands.has(b) ? 0.12 : 1, transition: 'opacity 200ms ease' }}
                            >
                                <div className="w-3 h-3 rounded" style={{ backgroundColor: toColor(b) }} />
                                <div className="text-xs text-gray-600 dark:text-gray-300">{b.toUpperCase()}</div>
                            </div>
                        )}
                    </div>
                    {survey_matches && Object.keys(survey_matches).length > 0 && (
                        <label className="flex items-center gap-2 text-xs cursor-pointer select-none px-2 py-1 rounded hover:bg-gray-100 dark:hover:bg-slate-700">
                            <input
                                type="checkbox"
                                checked={includeSurveyMatches}
                                onChange={(e) => setIncludeSurveyMatches(e.target.checked)}
                                className="w-4 h-4"
                            />
                            <span className="text-gray-600 dark:text-gray-300">Matches</span>
                        </label>
                    )}
                    <label className="flex items-center gap-2 text-xs cursor-pointer select-none px-2 py-1 rounded hover:bg-gray-100 dark:hover:bg-slate-700">
                        <input
                            type="checkbox"
                            checked={includeForcedPhot}
                            onChange={(e) => setIncludeForcedPhot(e.target.checked)}
                            className="w-4 h-4"
                        />
                        <span className="text-gray-600 dark:text-gray-300">ForcedPhot</span>
                    </label>
                    {hasStacks && (
                        <label className="flex items-center gap-2 text-xs cursor-pointer select-none px-2 py-1 rounded hover:bg-gray-100 dark:hover:bg-slate-700">
                            <input
                                type="checkbox"
                                checked={includeStacks}
                                onChange={(e) => setIncludeStacks(e.target.checked)}
                                className="w-4 h-4"
                            />
                            <span className="text-gray-600 dark:text-gray-300">Stacks</span>
                        </label>
                    )}
                    <label className="flex items-center gap-2 text-xs cursor-pointer select-none px-2 py-1 rounded hover:bg-gray-100 dark:hover:bg-slate-700">
                        <input
                            type="checkbox"
                            checked={includeUpperLimits}
                            onChange={(e) => setIncludeUpperLimits(e.target.checked)}
                            className="w-4 h-4"
                        />
                        <span className="text-gray-600 dark:text-gray-300">Upperlimits</span>
                    </label>
                    {tnsPoints.length > 0 && (
                        <label className="flex items-center gap-2 text-xs cursor-pointer select-none px-2 py-1 rounded hover:bg-gray-100 dark:hover:bg-slate-700">
                            <input
                                type="checkbox"
                                checked={includeTns}
                                onChange={(e) => setIncludeTns(e.target.checked)}
                                className="w-4 h-4"
                            />
                            <span className="text-gray-600 dark:text-gray-300">TNS</span>
                        </label>
                    )}
                    {fitCurves.length > 0 && (
                        <label className="flex items-center gap-2 text-xs cursor-pointer select-none px-2 py-1 rounded hover:bg-gray-100 dark:hover:bg-slate-700">
                            <input
                                type="checkbox"
                                checked={includeFit}
                                onChange={(e) => setIncludeFit(e.target.checked)}
                                className="w-4 h-4"
                            />
                            <span className="text-gray-600 dark:text-gray-300">Fit</span>
                        </label>
                    )}
                    {setExpandedDialogOpen && (
                        <button onClick={() => setExpandedDialogOpen(true)} title="Expand" className="p-1 rounded hover:bg-slate-100">
                            <Maximize2 className="w-4 h-4 text-gray-600" />
                        </button>
                    )}
                </div>
            </div>

            <svg width={size.width} height={size.height} onDoubleClick={onDoubleClick}>
                {/* background */}
                {/* <rect x={0} y={0} width={size.width} height={size.height} className="fill-transparent" rx={4} /> */}

                {/* grid and axes */}
                {/* horizontal grid (y ticks) */}
                {yTicks.map((yt, i) => {
                    const py = yToPixel(yt);
                    return <line key={`gy-${i}`} x1={pad.left} x2={size.width - pad.right} y1={py} y2={py} className="stroke-[#eef2f6] dark:stroke-slate-700" />;
                })}
                {/* vertical grid (x ticks) */}
                {xTicks.map((xt, i) => {
                    const px = xToPixel(xt);
                    return <line key={`gx-${i}`} x1={px} x2={px} y1={pad.top} y2={pad.top + plotH} className="stroke-[#f3f4f6] dark:stroke-slate-700" />;
                })}

                {/* axes labels and ticks */}
                {/* Y ticks labels (outside left) */}
                {yTicks.map((yt, i) => {
                    const py = yToPixel(yt);
                    return (
                        <text key={`yt-${i}`} x={pad.left - 8} y={py + 4} textAnchor="end" className="text-xs fill-gray-400 dark:fill-gray-300">{yt.toFixed(2)}</text>
                    );
                })}
                {/* X ticks labels */}
                {xTicks.map((xt, i) => {
                    const px = xToPixel(xt);
                    return (
                        <text key={`xt-${i}`} x={px} y={pad.top + plotH + 20} textAnchor="middle" className="text-xs fill-gray-400 dark:fill-gray-300">{xt.toFixed(1)}</text>
                    );
                })}

                {/* axis titles */}
                <text x={size.width / 2} y={size.height - 8} textAnchor="middle" className="text-sm fill-gray-600 dark:fill-gray-300">MJD</text>
                <text x={12} y={size.height / 2} transform={`rotate(-90 12 ${size.height / 2})`} textAnchor="middle" className="text-sm fill-gray-600 dark:fill-gray-300">AB mag</text>

                {/* plotting area clip */}
                <defs>
                    <clipPath id={clipId}>
                        <rect x={pad.left} y={pad.top} width={plotW} height={plotH} />
                    </clipPath>
                </defs>

                {/* points: detections error bars - rendered early so they're under the points */}
                <g clipPath={`url(#${clipId})`} style={{ pointerEvents: 'none' }}>
                    {detections.map((pt, i) => {
                        const { bandKey, isHidden, color } = getBandState(pt.band);
                        if (isHidden) return null;
                        const px = xToPixel(pt.t);
                        const sigma = Number(pt.sigma);
                        const hasSigma = Number.isFinite(sigma) && sigma > 0;
                        const capW = 6;
                        return hasSigma ? (
                            <g key={`errbar-${i}-${bandKey}`}>
                                <line x1={px} x2={px} y1={yToPixel(pt.mag - sigma)} y2={yToPixel(pt.mag + sigma)} stroke={color} strokeWidth={1.2} style={{ opacity: 0.9, transition: 'opacity 200ms ease' }} />
                                <line x1={px - capW} x2={px + capW} y1={yToPixel(pt.mag - sigma)} y2={yToPixel(pt.mag - sigma)} stroke={color} strokeWidth={1.2} style={{ opacity: 0.9, transition: 'opacity 200ms ease' }} />
                                <line x1={px - capW} x2={px + capW} y1={yToPixel(pt.mag + sigma)} y2={yToPixel(pt.mag + sigma)} stroke={color} strokeWidth={1.2} style={{ opacity: 0.9, transition: 'opacity 200ms ease' }} />
                            </g>
                        ) : null;
                    })}
                </g>

                {includeFit && (
                    <g clipPath={`url(#${clipId})`} style={{ pointerEvents: 'none' }}>
                        {fitCurves.map(curve => {
                            const { bandKey, isHidden, color } = getBandState(curve.band);
                            if (isHidden) return null;
                            return <path key={`fit-${bandKey}`} d={fitPath(curve)} fill="none" stroke={color} strokeWidth={1.5} style={{ opacity: 0.7 }} />;
                        })}
                    </g>
                )}

                {/* transparent overlay to capture drag events - rendered early so interactive elements are on top */}
                <rect
                    x={pad.left}
                    y={pad.top}
                    width={plotW}
                    height={plotH}
                    fill="transparent"
                    onMouseDown={onMouseDown}
                    onMouseMove={onMouseMove}
                    onMouseUp={onMouseUp}
                />

                {/* Interactive circles and polygons - rendered after overlay so they're on top */}
                <g clipPath={`url(#${clipId})`}>
                {detections.map((pt, i) => {
                    const { bandKey, isHidden, color } = getBandState(pt.band);
                    if (isHidden) return null;
                    const px = xToPixel(pt.t);
                    const py = yToPixel(pt.mag);
                    const isFromSurvey = pt.source === 'survey_match';
                    const size = 5;
                    const opacity = isFromSurvey ? 0.8 : 0.9;

                    return (
                        <g key={`d-hit-${i}-${bandKey}`}>
                            {/* invisible hit area */}
                            <circle
                                cx={px}
                                cy={py}
                                r={8}
                                fill="transparent"
                                style={{ pointerEvents: 'auto', cursor: 'pointer' }}
                                onMouseEnter={(e: React.MouseEvent<SVGCircleElement>) => {
                                    const rect = containerRef.current?.getBoundingClientRect();
                                    const clientX = e.clientX;
                                    const clientY = e.clientY;
                                    const x = rect ? clientX - rect.left : clientX;
                                    const y = rect ? clientY - rect.top : clientY;
                                    setTooltip({ visible: true, x, y, mag: pt.mag, t: pt.t, band: pt.band, sigma: Number(pt.sigma), nondet: false, snr: pt.snr, objectId: pt.objectId, origin: pt.origin });
                                }}
                                onMouseMove={(e: React.MouseEvent<SVGCircleElement>) => {
                                    const rect = containerRef.current?.getBoundingClientRect();
                                    const clientX = e.clientX;
                                    const clientY = e.clientY;
                                    const x = rect ? clientX - rect.left : clientX;
                                    const y = rect ? clientY - rect.top : clientY;
                                    setTooltip(prev => ({ ...prev, x, y }));
                                }}
                                onMouseLeave={() => setTooltip({ visible: false, x: 0, y: 0, snr: undefined, objectId: undefined })}
                            />
                            {/* visible marker: circle for main, square for survey_match */}
                            {isFromSurvey ? (
                                <rect
                                    x={px - size}
                                    y={py - size}
                                    width={size * 2}
                                    height={size * 2}
                                    fill={color}
                                    style={{ opacity, transition: 'opacity 200ms ease', pointerEvents: 'none' }}
                                />
                            ) : (
                                <circle
                                    cx={px}
                                    cy={py}
                                    r={size}
                                    {...markerStyle(pt.source, color)}
                                    style={{ opacity, transition: 'opacity 200ms ease, r 120ms ease', pointerEvents: 'none' }}
                                />
                            )}
                        </g>
                    );
                })}
                </g>

                {/* Interactive non-detection polygons */}
                <g clipPath={`url(#${clipId})`}>
                {includeUpperLimits && nondetectionsSeries.map((pt, i) => {
                    const { bandKey, isHidden, color } = getBandState(pt.band);
                    if (isHidden) return null;
                    const px = xToPixel(pt.t);
                    const py = yToPixel(pt.mag);
                    const isFromSurvey = pt.source === 'survey_match';

                    // Downward-facing triangle; slightly larger for main
                    const size = isFromSurvey ? 4 : 5;
                    const path = `${px - size},${py - size} ${px + size},${py - size} ${px},${py + size * 0.5}`;
                    const opacity = isFromSurvey ? 0.8 : 0.9;

                    return (
                        <g key={`nd-hit-${i}-${bandKey}`}>
                            {/* invisible hit area */}
                            <circle
                                cx={px}
                                cy={py}
                                r={8}
                                fill="transparent"
                                style={{ pointerEvents: 'auto', cursor: 'pointer' }}
                                onMouseEnter={(e: React.MouseEvent<SVGCircleElement>) => {
                                    const rect = containerRef.current?.getBoundingClientRect();
                                    const clientX = e.clientX;
                                    const clientY = e.clientY;
                                    const x = rect ? clientX - rect.left : clientX;
                                    const y = rect ? clientY - rect.top : clientY;
                                    setTooltip({ visible: true, x, y, mag: pt.mag, t: pt.t, band: pt.band, nondet: true, sigma: undefined, snr: undefined, objectId: pt.objectId, origin: pt.origin });
                                }}
                                onMouseMove={(e: React.MouseEvent<SVGCircleElement>) => {
                                    const rect = containerRef.current?.getBoundingClientRect();
                                    const clientX = e.clientX;
                                    const clientY = e.clientY;
                                    const x = rect ? clientX - rect.left : clientX;
                                    const y = rect ? clientY - rect.top : clientY;
                                    setTooltip(prev => ({ ...prev, x, y }));
                                }}
                                onMouseLeave={() => setTooltip({ visible: false, x: 0, y: 0, snr: undefined, objectId: undefined })}
                            />
                            {/* visible polygon */}
                            <polygon
                                points={path}
                                {...markerStyle(pt.source, color)}
                                style={{ opacity, transition: 'opacity 200ms ease', pointerEvents: 'none' }}
                            />
                        </g>
                    );
                })}
                </g>

                <g clipPath={`url(#${clipId})`}>
                {tnsDetections.map((pt, i) => {
                    const { bandKey, isHidden, color } = getBandState(pt.band);
                    if (isHidden) return null;
                    const px = xToPixel(pt.t);
                    const py = yToPixel(pt.mag);
                    const size = 6;
                    const hasSigma = Number.isFinite(pt.sigma) && pt.sigma > 0;
                    return (
                        <g key={`tns-d-${i}-${bandKey}`}>
                            {hasSigma && (
                                <line x1={px} x2={px} y1={yToPixel(pt.mag - pt.sigma)} y2={yToPixel(pt.mag + pt.sigma)} stroke={color} strokeWidth={1} style={{ opacity: 0.7, pointerEvents: 'none' }} />
                            )}
                            <polygon
                                points={`${px},${py - size} ${px + size},${py} ${px},${py + size} ${px - size},${py}`}
                                fill="none"
                                stroke={color}
                                strokeWidth={1.5}
                                style={{ pointerEvents: 'none' }}
                            />
                            <circle
                                cx={px}
                                cy={py}
                                r={8}
                                fill="transparent"
                                style={{ pointerEvents: 'auto', cursor: 'pointer' }}
                                onMouseEnter={(e) => showTooltip(e, { mag: pt.mag, t: pt.t, band: pt.band, sigma: pt.sigma, nondet: false, origin: pt.origin })}
                                onMouseLeave={() => setTooltip({ visible: false, x: 0, y: 0 })}
                            />
                        </g>
                    );
                })}
                {includeUpperLimits && tnsLimits.map((pt, i) => {
                    const { bandKey, isHidden, color } = getBandState(pt.band);
                    if (isHidden) return null;
                    const px = xToPixel(pt.t);
                    const py = yToPixel(pt.mag);
                    const size = 5;
                    return (
                        <g key={`tns-nd-${i}-${bandKey}`}>
                            <polygon
                                points={`${px - size},${py - size} ${px + size},${py - size} ${px},${py + size * 0.5}`}
                                fill="none"
                                stroke={color}
                                strokeWidth={1.5}
                                style={{ pointerEvents: 'none' }}
                            />
                            <circle
                                cx={px}
                                cy={py}
                                r={8}
                                fill="transparent"
                                style={{ pointerEvents: 'auto', cursor: 'pointer' }}
                                onMouseEnter={(e) => showTooltip(e, { mag: pt.mag, t: pt.t, band: pt.band, nondet: true, origin: pt.origin })}
                                onMouseLeave={() => setTooltip({ visible: false, x: 0, y: 0 })}
                            />
                        </g>
                    );
                })}
                </g>

                {/* selection rect */}
                {selection && (
                    <rect x={pad.left + selection.x} y={pad.top + selection.y} width={selection.w} height={selection.h} fill="#3b82f6" opacity={0.12} stroke="#3b82f6" strokeDasharray="4 2" />
                )}
            </svg>

            {/* tooltip outside SVG */}
            {tooltip.visible && (() => {
                const showOnLeft = tooltip.x > size.width / 2;
                return (
                <div style={{ position: 'absolute', left: showOnLeft ? tooltip.x - 12 : tooltip.x + 12, top: tooltip.y + 12, zIndex: 50, pointerEvents: 'none', transform: showOnLeft ? 'translateX(-100%)' : 'none' }}>
                    <div className="bg-white dark:bg-slate-800 text-xs border border-gray-300 dark:border-slate-600 rounded shadow-lg p-2 dark:text-gray-100" style={{ minWidth: 140 }}>
                        <div className="font-medium">Band: {String(tooltip.band).toUpperCase()}{tooltip.nondet ? ' (non-det)' : ''}</div>
                        <div>MJD: {tooltip.t?.toFixed(3)}</div>
                        {!tooltip.nondet && (
                            <>
                                <div>Mag: {tooltip.mag?.toFixed(3)} {tooltip.sigma !== undefined && Number.isFinite(tooltip.sigma) && tooltip.sigma > 0 ? `± ${tooltip.sigma?.toFixed(3)}` : ''}</div>
                                {tooltip.snr !== undefined && <div>SNR: {isNaN(tooltip.snr) ? 'N/A' : tooltip.snr.toFixed(2)}</div>}
                            </>
                        )}
                        <div>Lim mag: {tooltip.mag?.toFixed(3)}</div>
                        {tooltip.objectId && (
                            <div className="mt-1 text-xs text-gray-500 dark:text-gray-400">
                                Object ID: {tooltip.objectId}
                            </div>
                        )}
                        {tooltip.origin && (
                            <div className="mt-1 text-xs text-gray-500 dark:text-gray-400">{tooltip.origin}</div>
                        )}
                    </div>
                </div>
                );
            })()}
        </div>
    );
}

export default function Lightcurve({ data }: { data: LightcurveData }) {
    const [dialogOpen, setDialogOpen] = useState(false);
    const [helpDialogOpen, setHelpDialogOpen] = useState(false);
    const [villarFit, setVillarFit] = useState<VillarFit | null>(null);
    const objectId = data?.objectId;

    useEffect(() => {
        setVillarFit(null);
        if (!objectId?.startsWith('ZTF')) return;
        let active = true;
        fetchVillarFit('ztf', objectId)
            .then(fit => { if (active) setVillarFit(fit); })
            .catch(err => console.warn('Lightcurve: unable to fetch the Villar fit', err));
        return () => { active = false; };
    }, [objectId]);

    const fitCurves = useMemo(() => (villarFit ? villarCurves(villarFit) : []), [villarFit]);

    return (
        <Card className="@container/card col-span-1 @xl/main:col-span-2">
            <CardContent>
                <LightcurveInternal data={data} fitCurves={fitCurves} setExpandedDialogOpen={setDialogOpen} setHelpDialogOpen={setHelpDialogOpen} />
                <Dialog open={dialogOpen} onOpenChange={setDialogOpen}>
                    <DialogContent className="w-[min(1400px,95vw)] max-w-none sm:!max-w-none h-[90vh] flex flex-col">
                        <LightcurveInternal data={data} fitCurves={fitCurves} setHelpDialogOpen={setHelpDialogOpen} height='100%'/>
                    </DialogContent>
                </Dialog>

                {/* Help Dialog */}
                <Dialog open={helpDialogOpen} onOpenChange={setHelpDialogOpen}>
                    <DialogContent className="w-[min(1000px,95vw)] max-w-none sm:!max-w-none max-h-[90vh] overflow-auto">
                        <DialogHeader>
                            <DialogTitle className="text-xl">Understanding the Photometry Plot</DialogTitle>
                        </DialogHeader>
                        <div className="space-y-4 text-sm">
                            <div>
                                <h3 className="font-semibold mb-2">What This Plot Shows</h3>
                                <p className="text-gray-600 dark:text-gray-300">
                                    This plot displays the brightness history of the astronomical object over time, including previous alerts, forced photometry, and non-detections. The X-axis shows Modified Julian Date (MJD),
                                    and the Y-axis shows the AB magnitude (note: fainter objects have higher magnitude values, so the Y-axis is inverted).
                                    It takes advantage of data from multiple surveys to provide a comprehensive view of the object's photometric behavior,
                                    if available. We will refer to the survey_match from which the object originates as the "primary" survey_match, and any additional data from other surveys as "other surveys".
                                </p>
                            </div>

                            <div>
                                <h3 className="font-semibold mb-2">Data Markers</h3>
                                <div className="space-y-2 text-gray-600 dark:text-gray-300">
                                    <div className="flex items-start gap-2">
                                        <span className="font-medium">Circles:</span>
                                        <span>Detections from the "primary" survey_match. Error bars show the measurement uncertainty (±σ).</span>
                                    </div>
                                    <div className="flex items-start gap-2">
                                        <span className="font-medium">Squares:</span>
                                        <span>Detections from other surveys (when "Matches" is enabled).</span>
                                    </div>
                                    <div className="flex items-start gap-2">
                                        <span className="font-medium">Hollow circles and triangles:</span>
                                        <span>Detections and non-detections in stacks of several days of images (when "Stacks" is enabled).</span>
                                    </div>
                                    <div className="flex items-start gap-2">
                                        <span className="font-medium">Triangles:</span>
                                        <span>Non-detections from the "primary" survey_match, showing limiting magnitude (the object was fainter than this value).</span>
                                    </div>
                                    <div className="flex items-start gap-2">
                                        <span className="font-medium">Triangles (larger):</span>
                                        <span>Non-detections from other surveys.</span>
                                    </div>
                                    <div className="flex items-start gap-2">
                                        <span className="font-medium">Hollow diamonds and triangles:</span>
                                        <span>Detections and non-detections reported to TNS (when "TNS" is enabled).</span>
                                    </div>
                                    <div className="flex items-start gap-2">
                                        <span className="font-medium">Lines:</span>
                                        <span>Villar et al. (2019) model fitted to the ZTF g and r photometry (when "Fit" is enabled).</span>
                                    </div>
                                </div>
                            </div>

                            <div>
                                <h3 className="font-semibold mb-2">Filter Bands</h3>
                                <p className="text-gray-600 dark:text-gray-300">
                                    Different colored markers represent different photometric filters (bands), such as <span className="font-mono">g</span>, <span className="font-mono">r</span>, <span className="font-mono">i</span>, etc.
                                    Each filter captures light in a specific wavelength range.
                                </p>
                            </div>

                            <div>
                                <h3 className="font-semibold mb-2">Interactive Features</h3>
                                <div className="space-y-2 text-gray-600 dark:text-gray-300">
                                    <div className="flex items-start gap-2">
                                        <span className="font-medium">Hover:</span>
                                        <span>Move your cursor over any point to see detailed information.</span>
                                    </div>
                                    <div className="flex items-start gap-2">
                                        <span className="font-medium">Drag to zoom:</span>
                                        <span>Click and drag to select a region and zoom in on that area.</span>
                                    </div>
                                    <div className="flex items-start gap-2">
                                        <span className="font-medium">Double-click:</span>
                                        <span>Reset the zoom to show all data.</span>
                                    </div>
                                    <div className="flex items-start gap-2">
                                        <span className="font-medium">Click band legend:</span>
                                        <span>Toggle visibility of individual filter bands.</span>
                                    </div>
                                    <div className="flex items-start gap-2">
                                        <span className="font-medium">Double-click band:</span>
                                        <span>Show only that band (isolate it). Double-click again to show all bands.</span>
                                    </div>
                                </div>
                            </div>

                            <div>
                                <h3 className="font-semibold mb-2">Data Sources</h3>
                                <p className="text-gray-600 dark:text-gray-300">
                                    The plot combines data from the "primary" survey_match with data from other surveys' nearest objects, if any.
                                    Use the "Matches" checkbox to include or exclude cross-matched data from additional sources.
                                </p>
                            </div>
                        </div>
                    </DialogContent>
                </Dialog>
            </CardContent>
        </Card>
    );
}
