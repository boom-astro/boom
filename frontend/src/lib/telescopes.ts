import { type NightlyStat } from "@/lib/api";
import { type Catalog, type Footprint } from "@/lib/coverage";
import { ASKAP_FOOTPRINT, DESI_DR1_FOOTPRINT, ROMAN_FOOTPRINT } from "@/lib/footprints";

export const NIGHT_COLOR = "var(--chart-1)";

export type Telescope = {
  id: Exclude<keyof NightlyStat, "date" | "windows" | "ztf_private">;
  name: string;
  survey: string;
  instrument: string;
  color: string;
  extent: string;
  footprint: Footprint;
};

export type Site = {
  id: string;
  name: string;
  place: string;
  lat: number;
  lon: number;
  timeZone: string;
  label?: "upper-left" | "lower-left" | "upper-right" | "lower-right";
  kind?: "radio" | "spectroscope";
  telescopes: Telescope[];
};

export const SITES: Site[] = [
  {
    id: "palomar",
    name: "Palomar Observatory",
    place: "California, USA",
    lat: 33.3563,
    lon: -116.865,
    timeZone: "America/Los_Angeles",
    label: "upper-left",
    telescopes: [
      {
        id: "ztf",
        name: "ZTF",
        survey: "Zwicky Transient Facility",
        instrument: "48-inch Samuel Oschin Schmidt telescope",
        color: "var(--ztf)",
        extent: "δ > −31°",
        footprint: { decMin: -31 },
      },
      {
        id: "winter",
        name: "WINTER",
        survey: "Wide-field Infrared Transient Explorer",
        instrument: "1-m robotic infrared telescope",
        color: "var(--winter)",
        extent: "δ > −31°",
        footprint: { decMin: -31 },
      },
    ],
  },
  {
    id: "chile",
    name: "Cerro Pachón & Cerro Tololo",
    place: "Coquimbo, Chile",
    lat: -30.2069,
    lon: -70.7779,
    timeZone: "America/Santiago",
    label: "lower-left",
    telescopes: [
      {
        id: "lsst",
        name: "LSST",
        survey: "Legacy Survey of Space and Time",
        instrument: "8.4-m Simonyi Survey Telescope, Vera C. Rubin Observatory",
        color: "var(--lsst)",
        extent: "δ < +32°",
        footprint: { decMax: 32 },
      },
      {
        id: "decam",
        name: "DECam",
        survey: "Dark Energy Camera",
        instrument: "4-m Víctor M. Blanco Telescope, CTIO",
        color: "var(--decam)",
        extent: "δ < +32°",
        footprint: { decMax: 32 },
      },
    ],
  },
  {
    id: "murchison",
    name: "Murchison Observatory",
    place: "Western Australia",
    lat: -26.697,
    lon: 116.631,
    timeZone: "Australia/Perth",
    kind: "radio",
    telescopes: [
      {
        id: "askap",
        name: "ASKAP",
        survey: "Australian Square Kilometre Array Pathfinder",
        instrument: "36 12-m radio dishes, 943 MHz",
        color: "var(--askap)",
        extent: "Five deep fields",
        footprint: { raster: ASKAP_FOOTPRINT },
      },
    ],
  },
  {
    id: "texas",
    name: "Argus Array",
    place: "Texas, USA",
    lat: 30.68,
    lon: -104.02,
    timeZone: "America/Chicago",
    label: "lower-right",
    telescopes: [
      {
        id: "argus",
        name: "Argus",
        survey: "Argus Array",
        instrument: "1,200 small telescopes, 8,000 deg² in each exposure",
        color: "var(--argus)",
        extent: "δ > −30°",
        footprint: { decMin: -30 },
      },
    ],
  },
  {
    id: "kitt-peak",
    name: "Kitt Peak National Observatory",
    place: "Arizona, USA",
    lat: 31.9634,
    lon: -111.6,
    timeZone: "America/Phoenix",
    label: "lower-left",
    kind: "spectroscope",
    telescopes: [
      {
        id: "desi",
        name: "DESI",
        survey: "Dark Energy Spectroscopic Instrument",
        instrument: "5,000-fibre spectrograph on the 4-m Mayall Telescope",
        color: "var(--desi)",
        extent: "About 15,500 deg², none south of δ −30°",
        footprint: { raster: DESI_DR1_FOOTPRINT },
      },
    ],
  },
  {
    id: "apache-point",
    name: "Apache Point Observatory",
    place: "New Mexico, USA",
    lat: 32.7803,
    lon: -105.8203,
    timeZone: "America/Denver",
    label: "upper-right",
    kind: "spectroscope",
    telescopes: [
      {
        id: "sdss",
        name: "SDSS",
        survey: "Sloan Digital Sky Survey",
        instrument: "Fibre spectrographs on the 2.5-m Sloan Foundation Telescope",
        color: "var(--sdss)",
        extent: "Mostly δ > −14°",
        footprint: { decMin: -14 },
      },
    ],
  },
  {
    id: "las-campanas",
    name: "Las Campanas Observatory",
    place: "Atacama, Chile",
    lat: -29.0146,
    lon: -70.6926,
    timeZone: "America/Santiago",
    label: "lower-right",
    kind: "spectroscope",
    telescopes: [
      {
        id: "sdss",
        name: "SDSS",
        survey: "Sloan Digital Sky Survey",
        instrument: "Fibre spectrographs on the 2.5-m du Pont Telescope",
        color: "var(--sdss)",
        extent: "Mostly δ < −14°",
        footprint: { decMax: -14 },
      },
    ],
  },
  {
    id: "xinglong",
    name: "Xinglong Observatory",
    place: "Hebei, China",
    lat: 40.3958,
    lon: 117.5775,
    timeZone: "Asia/Shanghai",
    kind: "spectroscope",
    telescopes: [
      {
        id: "lamost",
        name: "LAMOST",
        survey: "Large Sky Area Multi-Object Fiber Spectroscopic Telescope",
        instrument: "4,000-fibre spectrograph on a 4-m reflecting Schmidt",
        color: "var(--lamost)",
        extent: "−10° < δ < +60°",
        footprint: { decMin: -10, decMax: 60 },
      },
    ],
  },
  {
    id: "paranal",
    name: "Paranal Observatory",
    place: "Antofagasta, Chile",
    lat: -24.6272,
    lon: -70.4042,
    timeZone: "America/Santiago",
    label: "upper-left",
    kind: "spectroscope",
    telescopes: [
      {
        id: "fourmost",
        name: "4MOST",
        survey: "4-metre Multi-Object Spectroscopic Telescope",
        instrument: "2,436-fibre spectrograph on the 4.1-m VISTA telescope",
        color: "var(--fourmost)",
        extent: "−70° < δ < +5°",
        footprint: { decMin: -70, decMax: 5 },
      },
    ],
  },
];

export const SPECTRA_RELEASES: (Catalog & { color: string })[] = [
  {
    id: "desi",
    name: "DESI DR1",
    description: "DESI spectra",
    extent: "About 15,500 deg², none south of δ −30°",
    footprint: { raster: DESI_DR1_FOOTPRINT },
    color: "var(--desi)",
  },
  {
    id: "sdss",
    name: "SDSS DR20",
    description: "SDSS optical and infrared spectra",
    extent: "All sky, from Apache Point and Las Campanas",
    footprint: {},
    color: "var(--sdss)",
  },
  {
    id: "lamost",
    name: "LAMOST DR12",
    description: "LAMOST low and medium resolution spectra",
    extent: "−10° < δ < +60°",
    footprint: { decMin: -10, decMax: 60 },
    color: "var(--lamost)",
  },
];

export type SpaceTelescope = Pick<Telescope, "id" | "name" | "survey" | "instrument" | "color" | "extent" | "footprint"> & {
  orbit: string;
};

export const SPACE_TELESCOPES: SpaceTelescope[] = [
  {
    id: "roman",
    name: "Roman",
    survey: "Nancy Grace Roman Space Telescope",
    instrument: "2.4-m telescope, Wide Field Instrument",
    color: "var(--roman)",
    extent: "Wide, Galactic plane and time-domain surveys, about 6,000 deg²",
    footprint: { raster: ROMAN_FOOTPRINT },
    orbit: "Sun–Earth L2",
  },
];

const clockFormats = new Map<string, Intl.DateTimeFormat>();

function clockFormat(timeZone: string, offset: boolean): Intl.DateTimeFormat {
  const key = `${timeZone}|${offset}`;
  let format = clockFormats.get(key);
  if (!format) {
    format = new Intl.DateTimeFormat("en-US", {
      timeZone,
      hour: "2-digit",
      minute: "2-digit",
      hourCycle: "h23",
      ...(offset ? { timeZoneName: "shortOffset" } : {}),
    });
    clockFormats.set(key, format);
  }
  return format;
}

export function formatUtcOffset(ms: number, timeZone: string): string {
  const zone = clockFormat(timeZone, true).formatToParts(ms).find((part) => part.type === "timeZoneName");
  return zone?.value.replace("GMT", "UTC") ?? "";
}

export function formatClock(ms: number, timeZone: string, withOffset = false): string {
  const time = clockFormat(timeZone, false).format(ms);
  return withOffset ? `${time} ${formatUtcOffset(ms, timeZone)}` : time;
}
