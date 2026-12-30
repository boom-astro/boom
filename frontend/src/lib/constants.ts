export const PAPER_URL = "https://arxiv.org/abs/2511.00164";
export const ACKNOWLEDGMENTS_TEXT =
  "The Babamul alerts broker and BOOM software infrastructure (du Laz et al. 2026) " +
  "is co-developed by the California Institute of Technology and the University of Minnesota. " +
  "This work acknowledges support from the National Science Foundation through " +
  "AST Award No. 2432476 (PI Kasliwal; co-PI Coughlin) and leverages experience " +
  "from the Zwicky Transient Facility (co-PIs Graham and Kasliwal).";
// Surveys Babamul carries alerts for. The slugs are the ones the API uses in
// paths and the ones that appear in Kafka topic names, so they are the same
// string end to end rather than a display label.
export const ZTF = "ztf";
export const LSST = "lsst";
export const ROMAN = "roman";

export const SURVEYS = [LSST, ZTF, ROMAN] as const;

export const SURVEY_COLORS = {
  ztf: "var(--chart-1)",
  lsst: "var(--chart-2)",
  decam: "var(--chart-3)",
  winter: "var(--chart-4)",
  askap: "var(--chart-5)",
  argus: "var(--argus)",
  roman: "var(--roman)",
  fourmost: "var(--fourmost)",
} as const;
export type Survey = (typeof SURVEYS)[number];

// These alerts are also on their category topic: leave them out of totals.
export const GW_TOPIC = "babamul.lsst.gw";

// Every Babamul Kafka topic, named `babamul.{survey}.{cross-match}.{class}`,
// except GW_TOPIC.
// Listed rather than generated from the parts: the combinations aren't a full
// product — only LSST has an `unknown` class.
export const KAFKA_TOPICS = [
  "babamul.ztf.no-lsst-match.stellar",
  "babamul.ztf.lsst-match.stellar",
  "babamul.ztf.no-lsst-match.hosted",
  "babamul.ztf.lsst-match.hosted",
  "babamul.ztf.no-lsst-match.hostless",
  "babamul.ztf.lsst-match.hostless",
  "babamul.lsst.no-ztf-match.stellar",
  "babamul.lsst.ztf-match.stellar",
  "babamul.lsst.no-ztf-match.hosted",
  "babamul.lsst.ztf-match.hosted",
  "babamul.lsst.no-ztf-match.hostless",
  "babamul.lsst.ztf-match.hostless",
  "babamul.lsst.no-ztf-match.unknown",
  "babamul.lsst.ztf-match.unknown",
  GW_TOPIC,
  "babamul.roman.no-lsst-match.hosted",
  "babamul.roman.lsst-match.hosted",
  "babamul.roman.no-lsst-match.hostless",
  "babamul.roman.lsst-match.hostless",
] as string[];
