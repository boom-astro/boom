import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { IconClock, IconInfoCircle, IconMoonStars, IconSun, IconSunset2 } from "@tabler/icons-react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardAction, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Label } from "@/components/ui/label";
import { Switch } from "@/components/ui/switch";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import NightMap from "@/components/telescopes/NightMap";
import NightTimeline from "@/components/telescopes/NightTimeline";
import boomLogo from "@/assets/boom-logo.png";
import api, { surveysWithAlerts, type NightlyStat } from "@/lib/api";
import { sendingSurveys, useLiveIngest } from "@/lib/liveIngest";
import { CATALOG_COLORS, CATALOGS, type Coverage } from "@/lib/coverage";
import { nextCrossing, skyState, sunAltitudeAt, type SkyState } from "@/lib/sun";
import {
  formatClock,
  NIGHT_COLOR,
  SITES,
  SPACE_TELESCOPES,
  SPECTRA_RELEASES,
  type Site,
  type Telescope,
} from "@/lib/telescopes";

const DAY_MS = 86_400_000;
const MAX_SELECTED = 2;
const STATS_REFRESH_MS = 10 * 60_000;

const STATES: Record<SkyState, { title: string; icon: typeof IconSun }> = {
  night: { title: "Night", icon: IconMoonStars },
  twilight: { title: "Twilight", icon: IconSunset2 },
  day: { title: "Day", icon: IconSun },
};

const OBSERVING_CONVENTION =
  "A survey observes once the Sun is 12° below the horizon at its observatory. " +
  "Drag the timeline, or focus it and use the arrow keys, to move through time.";

const NIGHT_CONVENTION =
  "Alerts are grouped by observing night, local noon to local noon at the observatory. " +
  "A night is labeled by its evening date. Roman and the spectroscopic surveys use noon to noon UTC.";

const COVERAGE_CONVENTION =
  "Click one to show the sky it covers, and a second one to compare. " +
  "The shading marks where on Earth that sky is overhead at the selected time.";

const TELESCOPES = SITES.flatMap((site) => site.telescopes.map((telescope) => ({ site, telescope })));

const ALL_TELESCOPES = [
  ...new Map([...TELESCOPES.map(({ telescope }) => telescope), ...SPACE_TELESCOPES].map((telescope) => [telescope.id, telescope])).values(),
];

const COVERAGES = new Map<string, Coverage>([
  ...TELESCOPES.map(({ site, telescope }): [string, Coverage] => [`${site.id}-${telescope.id}`, {
    id: `${site.id}-${telescope.id}`,
    color: telescope.color,
    origin: [site.lon, site.lat],
    footprint: telescope.footprint,
  }]),
  ...SPACE_TELESCOPES.map((telescope): [string, Coverage] => [telescope.id, {
    id: telescope.id,
    color: telescope.color,
    origin: null,
    footprint: telescope.footprint,
  }]),
  ...CATALOGS.map((catalog): [string, Coverage] => [catalog.id, {
    id: catalog.id,
    color: CATALOG_COLORS[0],
    origin: null,
    footprint: catalog.footprint,
  }]),
  ...SPECTRA_RELEASES.map((release): [string, Coverage] => [release.id, {
    id: release.id,
    color: release.color,
    origin: null,
    footprint: release.footprint,
  }]),
]);

const RELEASE_IDS = new Set<string>(SPECTRA_RELEASES.map((release) => release.id));

const utcFormat = new Intl.DateTimeFormat("en-US", {
  timeZone: "UTC",
  weekday: "short",
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
});

function formatDuration(ms: number): string {
  const minutes = Math.round(Math.abs(ms) / 60_000);
  const days = Math.floor(minutes / 1440);
  const hours = Math.floor((minutes % 1440) / 60);
  if (days) return `${days}d ${hours}h`;
  return hours ? `${hours}h ${String(minutes % 60).padStart(2, "0")}m` : `${minutes % 60}m`;
}

function formatOffset(ms: number): string {
  if (Math.abs(ms) < 60_000) return "now";
  return ms > 0 ? `${formatDuration(ms)} from now` : `${formatDuration(ms)} ago`;
}

function useClock() {
  const timeRef = useRef(Date.now());
  const [time, setTime] = useState(timeRef.current);
  const [live, setLive] = useState(true);

  useEffect(() => {
    if (!live) return;
    const tick = () => {
      timeRef.current = Date.now();
      setTime(timeRef.current);
    };
    tick();
    const id = setInterval(tick, 1000);
    return () => clearInterval(id);
  }, [live]);

  const seek = useCallback((ms: number) => {
    timeRef.current = ms;
    setTime(ms);
    setLive(false);
  }, [timeRef]);

  return { timeRef, time, live, goLive: () => setLive(true), seek };
}

function siteState(site: Site, ms: number): SkyState {
  return skyState(sunAltitudeAt(ms, site.lat, site.lon));
}

function InfoTooltip({ children }: { children: string }) {
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <IconInfoCircle className="text-muted-foreground size-4 cursor-help" />
      </TooltipTrigger>
      <TooltipContent side="right" className="max-w-xs">{children}</TooltipContent>
    </Tooltip>
  );
}

function SkyBadge({ state }: { state: SkyState }) {
  const { title, icon: Icon } = STATES[state];
  return (
    <Badge
      variant="outline"
      className="text-muted-foreground px-1.5"
      style={state === "night" ? {
        borderColor: NIGHT_COLOR,
        color: NIGHT_COLOR,
        backgroundColor: `color-mix(in oklch, ${NIGHT_COLOR} 15%, transparent)`,
      } : undefined}
    >
      <Icon />
      {title}
    </Badge>
  );
}

function CoverageChip({ name, color, detail, selected, onClick }: {
  name: string;
  color: string;
  detail: string;
  selected: boolean;
  onClick: () => void;
}) {
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <button
          type="button"
          aria-pressed={selected}
          onClick={onClick}
          className="hover:bg-accent flex cursor-pointer items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs transition-colors"
          style={selected ? {
            borderColor: color,
            backgroundColor: `color-mix(in oklch, ${color} 18%, transparent)`,
          } : undefined}
        >
          <span className="size-1.5 shrink-0 rounded-full" style={{ backgroundColor: color }} />
          {name}
        </button>
      </TooltipTrigger>
      <TooltipContent side="bottom">{detail}</TooltipContent>
    </Tooltip>
  );
}

function LegendLabel({ label, hint }: { label: string; hint: string }) {
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <span className="text-muted-foreground mr-1 cursor-help text-xs">
          {label}
        </span>
      </TooltipTrigger>
      <TooltipContent side="top" className="max-w-xs">{hint}</TooltipContent>
    </Tooltip>
  );
}

type Selection = { id: string; color: string };

function CoverageLegend({ telescopes, selected, onSelect, showReleases, onShowReleases }: {
  telescopes: typeof TELESCOPES;
  selected: Selection[];
  onSelect: (id: string) => void;
  showReleases: boolean;
  onShowReleases: (show: boolean) => void;
}) {
  return (
    <div className="mt-4 space-y-2">
      <div className="flex flex-wrap items-center gap-1.5 sm:hidden">
        <span className="text-muted-foreground mr-1 text-xs">Telescopes</span>
        {telescopes.map(({ site, telescope }) => (
          <CoverageChip
            key={`${site.id}-${telescope.id}`}
            name={telescope.name}
            color={telescope.color}
            detail={`${telescope.survey} · ${telescope.extent}`}
            selected={selected.some((selection) => selection.id === `${site.id}-${telescope.id}`)}
            onClick={() => onSelect(`${site.id}-${telescope.id}`)}
          />
        ))}
        {SPACE_TELESCOPES.map((telescope) => (
          <CoverageChip
            key={telescope.id}
            name={telescope.name}
            color={telescope.color}
            detail={`${telescope.survey} · ${telescope.extent}`}
            selected={selected.some((selection) => selection.id === telescope.id)}
            onClick={() => onSelect(telescope.id)}
          />
        ))}
      </div>
      <div className="flex flex-wrap items-center gap-1.5">
        <LegendLabel label="Crossmatched catalogs" hint={`Catalogs BOOM crossmatches each alert with. ${COVERAGE_CONVENTION}`} />
        {CATALOGS.map((catalog) => (
          <CoverageChip
            key={catalog.id}
            name={catalog.name}
            color={selected.find((selection) => selection.id === catalog.id)?.color ?? CATALOG_COLORS[0]}
            detail={`${catalog.description} · ${catalog.extent}`}
            selected={selected.some((selection) => selection.id === catalog.id)}
            onClick={() => onSelect(catalog.id)}
          />
        ))}
      </div>
      <div className="flex flex-wrap items-center gap-1.5">
        <LegendLabel
          label="Spectroscopic releases"
          hint={`Spectra from each survey's public data release. ${COVERAGE_CONVENTION}`}
        />
        {SPECTRA_RELEASES.map((release) => (
          <CoverageChip
            key={release.id}
            name={release.name}
            color={release.color}
            detail={`${release.description} · ${release.extent}`}
            selected={selected.some((selection) => selection.id === release.id)}
            onClick={() => onSelect(release.id)}
          />
        ))}
        <span className="ml-2 flex items-center gap-2">
          <Switch id="show-releases" size="sm" checked={showReleases} onCheckedChange={onShowReleases} />
          <Label htmlFor="show-releases" className="text-muted-foreground cursor-pointer text-xs font-normal">
            Telescopes on the map
          </Label>
        </span>
      </div>
    </div>
  );
}

function TelescopeCell({ telescope, idle }: {
  telescope: Pick<Telescope, "name" | "survey" | "instrument" | "color">;
  idle: boolean;
}) {
  return (
    <TableCell>
      <div className="flex items-start gap-2">
        <span className="mt-1.5 size-2.5 shrink-0 rounded-full" style={{ backgroundColor: telescope.color }} />
        <div>
          <div className="font-medium">
            {telescope.name}
            <span className="text-muted-foreground ml-2 text-xs font-normal">{telescope.survey}</span>
          </div>
          <div className="text-muted-foreground text-xs">{telescope.instrument}</div>
          {idle && <div className="text-muted-foreground text-xs italic">No alerts yet</div>}
        </div>
      </div>
    </TableCell>
  );
}

function BoomHub({ receiving, ref }: { receiving: boolean; ref: React.Ref<HTMLDivElement> }) {
  return (
    <div ref={ref} className="relative z-10 size-9 shrink-0 justify-self-center max-sm:order-last">
      <div
        className={`absolute -inset-1 rounded-full blur-md transition-colors duration-700 ${receiving ? "bg-indigo-400/60" : "bg-indigo-400/25"}`}
      />
      {receiving && (
        <div className="absolute inset-0 animate-ping rounded-full ring-2 ring-indigo-300/60 [animation-duration:2.4s]" />
      )}
      <img src={boomLogo} alt="BOOM" className="relative size-full rounded-full shadow-lg ring-2 ring-white/90" />
    </div>
  );
}

function Legend() {
  return (
    <div className="text-muted-foreground flex flex-wrap items-center gap-3 pt-0.5 text-xs sm:justify-end">
      <span className="flex items-center gap-1.5">
        <span className="inline-block size-3 shrink-0 rounded-full bg-amber-300" />
        Sun
      </span>
      <span className="flex items-center gap-1.5">
        <span className="inline-block w-3 shrink-0 border-t border-amber-500" />
        Sunset line
      </span>
      <span className="flex items-center gap-1.5">
        <span className="inline-block w-3 shrink-0 border-t border-dashed border-indigo-400" />
        Sun 12° below the horizon
      </span>
    </div>
  );
}

export default function Telescopes() {
  const { timeRef, time, live, goLive, seek } = useClock();
  const [nights, setNights] = useState<NightlyStat[]>([]);
  const [withAlerts, setWithAlerts] = useState<Set<string> | null>(null);
  const [selected, setSelected] = useState<Selection[]>([]);
  const [showReleases, setShowReleases] = useState(false);
  const sites = useMemo(() => showReleases ? SITES : SITES
    .map((site) => ({ ...site, telescopes: site.telescopes.filter((telescope) => !RELEASE_IDS.has(telescope.id)) }))
    .filter((site) => site.telescopes.length > 0), [showReleases]);
  const telescopes = sites.flatMap((site) => site.telescopes.map((telescope) => ({ site, telescope })));
  const toggleReleases = useCallback((show: boolean) => {
    setShowReleases(show);
    if (!show) {
      setSelected((current) => current.filter((selection) => !TELESCOPES.some(({ site, telescope }) =>
        RELEASE_IDS.has(telescope.id) && selection.id === `${site.id}-${telescope.id}`)));
    }
  }, []);
  const hubRef = useRef<HTMLDivElement>(null);
  const ingest = useLiveIngest(true);
  const sending = useMemo(() => {
    const surveys = sendingSurveys(ingest.data, time);
    return new Set(SITES.filter((site) => site.telescopes.some((t) => surveys.has(t.id))).map((site) => site.id));
  }, [ingest.data, time]);
  const select = useCallback((id: string) => setSelected((current) => {
    if (current.some((selection) => selection.id === id)) return current.filter((selection) => selection.id !== id);
    const kept = current.slice(1 - MAX_SELECTED);
    const free = CATALOG_COLORS.find((color) => !kept.some((selection) => selection.color === color));
    const isCatalog = CATALOGS.some((catalog) => catalog.id === id);
    return [...kept, { id, color: isCatalog && free ? free : COVERAGES.get(id)!.color }];
  }), []);
  const coverages = useMemo(
    () => selected.map(({ id, color }) => ({ ...COVERAGES.get(id)!, color })),
    [selected],
  );

  useEffect(() => {
    const load = () => {
      const now = Date.now();
      const start = new Date(now - 2 * DAY_MS).toISOString().slice(0, 10);
      const end = new Date(now).toISOString().slice(0, 10);
      api.fetchStats(start, end).then(setNights).catch(() => {});
    };
    load();
    const id = setInterval(load, STATS_REFRESH_MS);
    return () => clearInterval(id);
  }, []);

  useEffect(() => {
    api.fetchCollectionStats().then((stats) => setWithAlerts(surveysWithAlerts(stats.collections))).catch(() => {});
  }, []);

  const idle = useMemo(
    () => new Set(ALL_TELESCOPES.filter((telescope) => withAlerts && !withAlerts.has(telescope.id)).map((telescope) => telescope.id)),
    [withAlerts],
  );

  const now = Date.now();
  const alerts = (telescope: Pick<Telescope, "id">, nightsAgo: number) => {
    const tonight = nights.findIndex((night) => {
      const window = night.windows?.[telescope.id];
      return window !== undefined && Date.parse(window.start) <= now && now < Date.parse(window.end);
    });
    return tonight < nightsAgo ? undefined : nights[tonight - nightsAgo][telescope.id];
  };

  const states = new Map(SITES.map((site) => [site.id, siteState(site, time)]));
  const changes = new Map(SITES.map((site) => [site.id, nextCrossing(time, site.lat, site.lon)]));
  const receiving = sending.size > 0;
  const countCells = (telescope: Pick<Telescope, "id">) => [0, 1].map((nightsAgo) => {
    const count = alerts(telescope, nightsAgo);
    return (
      <TableCell key={nightsAgo} className="text-right tabular-nums">
        {count !== undefined ? count.toLocaleString() : "-"}
      </TableCell>
    );
  });

  const counted = ALL_TELESCOPES.filter((telescope) =>
    (showReleases || !RELEASE_IDS.has(telescope.id)) && alerts(telescope, 0) !== undefined);
  const tonight = counted.reduce((n, telescope) => n + (alerts(telescope, 0) ?? 0), 0);

  return (
    <div className="px-4 lg:px-6 space-y-4">
      <Card>
        <CardHeader>
          <div className="grid items-center gap-4 sm:grid-cols-[1fr_auto_1fr]">
            <div className="space-y-1.5">
              <CardTitle>Telescopes</CardTitle>
              <CardDescription>Observatories whose alerts BOOM ingests</CardDescription>
            </div>
            <BoomHub receiving={receiving} ref={hubRef} />
            <Legend />
          </div>
        </CardHeader>
        <CardContent>
          <NightMap
            sites={sites}
            satellites={SPACE_TELESCOPES}
            sending={sending}
            idle={idle}
            timeRef={timeRef}
            hubRef={hubRef}
            coverages={coverages}
            onSelect={select}
          />
          <CoverageLegend
            telescopes={telescopes}
            selected={selected}
            onSelect={select}
            showReleases={showReleases}
            onShowReleases={toggleReleases}
          />
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <div className="flex flex-wrap items-center justify-between gap-4">
            <div className="space-y-1.5">
              <CardTitle className="flex items-center gap-1.5">
                Night Windows
                <InfoTooltip>{OBSERVING_CONVENTION}</InfoTooltip>
              </CardTitle>
              <CardDescription className="tabular-nums">
                {utcFormat.format(time)} UTC · {live ? "live" : formatOffset(time - now)}
              </CardDescription>
            </div>
            {!live && (
              <Button variant="outline" size="sm" onClick={goLive}>
                <IconClock />
                Now
              </Button>
            )}
          </div>
        </CardHeader>
        <CardContent>
          <NightTimeline sites={sites} timeRef={timeRef} time={time} onSeek={seek} />
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-1.5">
            Telescopes
            <InfoTooltip>{NIGHT_CONVENTION}</InfoTooltip>
          </CardTitle>
          <CardDescription>
            {telescopes.length} telescopes at {sites.length} observatories, and {SPACE_TELESCOPES.length} in space
          </CardDescription>
          {counted.length > 0 && (
            <CardAction className="text-right">
              <div className="text-2xl font-semibold tabular-nums">{tonight.toLocaleString()}</div>
              <div className="text-muted-foreground text-xs">alerts tonight</div>
            </CardAction>
          )}
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Telescope</TableHead>
                <TableHead>Observatory</TableHead>
                <TableHead>Local time</TableHead>
                <TableHead>Sky</TableHead>
                <TableHead>Next change</TableHead>
                <TableHead className="text-right">Tonight</TableHead>
                <TableHead className="text-right">Last night</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {telescopes.map(({ site, telescope }) => {
                const state = states.get(site.id)!;
                const change = changes.get(site.id);
                return (
                  <TableRow key={`${site.id}-${telescope.id}`} className={idle.has(telescope.id) ? "opacity-50" : undefined}>
                    <TelescopeCell telescope={telescope} idle={idle.has(telescope.id)} />
                    <TableCell>
                      <div>{site.name}</div>
                      <div className="text-muted-foreground text-xs">{site.place}</div>
                    </TableCell>
                    <TableCell className="tabular-nums">{formatClock(time, site.timeZone, true)}</TableCell>
                    <TableCell>
                      <SkyBadge state={state} />
                    </TableCell>
                    <TableCell className="tabular-nums">
                      {change != null ? (
                        <>
                          <div>
                            {state === "night" ? "Dark until" : "Dark from"} {formatClock(change, site.timeZone, true)}
                          </div>
                          <div className="text-muted-foreground text-xs">in {formatDuration(change - time)}</div>
                        </>
                      ) : "-"}
                    </TableCell>
                    {countCells(telescope)}
                  </TableRow>
                );
              })}
              {SPACE_TELESCOPES.map((telescope) => (
                <TableRow key={telescope.id} className={idle.has(telescope.id) ? "opacity-50" : undefined}>
                  <TelescopeCell telescope={telescope} idle={idle.has(telescope.id)} />
                  <TableCell>
                    <div>{telescope.orbit}</div>
                    <div className="text-muted-foreground text-xs">Space</div>
                  </TableCell>
                  <TableCell>-</TableCell>
                  <TableCell>-</TableCell>
                  <TableCell>-</TableCell>
                  {countCells(telescope)}
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
    </div>
  );
}
