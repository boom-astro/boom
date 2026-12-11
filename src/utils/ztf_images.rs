use crate::utils::bson_number;
use crate::utils::discovery::{ztf_band, ztf_mid_exposure, ALERTS_COLLECTION};
use crate::utils::heliolinc::{magnitude_term, v_offset, State};
use crate::utils::linking::angular_separation_deg;
use crate::utils::moc::{moc_from_cone, moc_hpx_filter, HpxMoc};
use crate::utils::orbit_fit::predict_radec;
use crate::utils::sso_geometry::ZTF;
use crate::utils::tracks::ZtfImages;
use futures::TryStreamExt;
use mongodb::bson::{doc, Document};
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

const SAMPLE_DAYS: f64 = 0.02;
const CONE_SPACING_DEG: f64 = 0.1;
const FIND_RADIUS_DEG: f64 = 0.7;
const CONES_PER_QUERY: usize = 10;
const MAX_PATH_DEG: f64 = 20.0;
const EDGE_DEG: f64 = 0.05;
const DEPTH_MARGIN_MAG: f64 = 0.5;
const SEEN_ARCSEC: f64 = 10.0;
const SPAN_PAD_DAYS: f64 = 0.01;

static FIELDS: LazyLock<HashMap<i32, (f64, f64)>> = LazyLock::new(|| {
    include_str!("ztf_images/fields.txt")
        .lines()
        .skip(1)
        .filter_map(|line| {
            let mut parts = line.split(',').map(str::trim);
            let id = parts.next()?.parse().ok()?;
            let ra = parts.next()?.parse().ok()?;
            let dec = parts.next()?.parse().ok()?;
            Some((id, (ra, dec)))
        })
        .collect()
});

static QUADRANTS: LazyLock<Vec<[f64; 4]>> = LazyLock::new(|| {
    include_str!("ztf_images/quadrants.txt")
        .lines()
        .skip(1)
        .filter_map(|line| {
            let values: Vec<f64> = line
                .split(',')
                .skip(1)
                .filter_map(|v| v.trim().parse().ok())
                .collect();
            values.try_into().ok()
        })
        .collect()
});

pub fn edge_distance_deg(field: i32, rcid: i32, ra: f64, dec: f64) -> Option<f64> {
    let &(field_ra, field_dec) = FIELDS.get(&field)?;
    let &[ew_min, ew_max, ns_min, ns_max] = QUADRANTS.get(usize::try_from(rcid).ok()?)?;
    let (tilt, lon, lat) = (
        field_dec.to_radians(),
        (ra - field_ra).to_radians(),
        dec.to_radians(),
    );
    let (x, y, z) = (lat.cos() * lon.cos(), lat.cos() * lon.sin(), lat.sin());
    let ns = (z * tilt.cos() - x * tilt.sin()).clamp(-1.0, 1.0).asin();
    let ew = y.atan2(x * tilt.cos() + z * tilt.sin()).to_degrees() * ns.cos();
    let ns = ns.to_degrees();
    Some(
        (ew - ew_min)
            .min(ew_max - ew)
            .min(ns - ns_min)
            .min(ns_max - ns),
    )
}

#[derive(Debug, Clone, PartialEq)]
pub struct Image {
    pub jd: f64,
    pub field: i32,
    pub rcid: i32,
    pub band: Option<char>,
    pub limit: f64,
    pub member: bool,
    pub positives: Vec<(f64, f64)>,
}

pub fn count_images(
    images: &[Image],
    first_jd: f64,
    last_jd: f64,
    at: impl Fn(f64, Option<char>) -> Option<(f64, f64, f64)>,
) -> ZtfImages {
    let span = first_jd - SPAN_PAD_DAYS..=last_jd + SPAN_PAD_DAYS;
    let mut counts = ZtfImages {
        expected: 0,
        seen: 0,
    };
    for image in images.iter().filter(|i| span.contains(&i.jd)) {
        let Some((ra, dec, mag)) = at(image.jd, image.band) else {
            continue;
        };
        if image.limit - mag < DEPTH_MARGIN_MAG
            || edge_distance_deg(image.field, image.rcid, ra, dec).is_none_or(|d| d < EDGE_DEG)
        {
            continue;
        }
        counts.expected += 1;
        if image.member
            || image
                .positives
                .iter()
                .any(|&(r, d)| angular_separation_deg(ra, dec, r, d) * 3600.0 <= SEEN_ARCSEC)
        {
            counts.seen += 1;
        }
    }
    counts
}

fn image_of(candidate: &Document) -> Option<(i64, Image)> {
    let number = |key: &str| candidate.get(key).and_then(bson_number);
    Some((
        candidate.get_i64("pid").ok()?,
        Image {
            jd: ztf_mid_exposure(number("jd")?, number("exptime")),
            field: number("field")? as i32,
            rcid: number("rcid")? as i32,
            band: ztf_band(number("fid").map(|f| f as i32)),
            limit: number("diffmaglim")?,
            member: false,
            positives: Vec::new(),
        },
    ))
}

pub async fn ztf_images(
    db: &mongodb::Database,
    state: &State,
    epoch_jd: f64,
    first_jd: f64,
    last_jd: f64,
    absolute_magnitude: f64,
    members: &HashSet<i64>,
) -> Result<Option<ZtfImages>, mongodb::error::Error> {
    let (start, end) = (first_jd - SPAN_PAD_DAYS, last_jd + SPAN_PAD_DAYS);
    let steps = ((end - start) / SAMPLE_DAYS).ceil().max(1.0) as usize;
    let path: Vec<(f64, f64, f64)> = (0..=steps)
        .map(|i| start + (end - start) * i as f64 / steps as f64)
        .filter_map(|jd| predict_radec(state, epoch_jd, jd, &ZTF).map(|(ra, dec)| (jd, ra, dec)))
        .collect();
    let length: f64 = path
        .windows(2)
        .map(|w| angular_separation_deg(w[0].1, w[0].2, w[1].1, w[1].2))
        .sum();
    let (Some(&first), Some(&last)) = (path.first(), path.last()) else {
        return Ok(None);
    };
    if length > MAX_PATH_DEG {
        return Ok(None);
    }
    let mut centres = vec![first];
    for &p in &path[1..] {
        let previous = centres[centres.len() - 1];
        if angular_separation_deg(previous.1, previous.2, p.1, p.2) >= CONE_SPACING_DEG {
            centres.push(p);
        }
    }
    centres.push(last);

    let alerts = db.collection::<Document>(ALERTS_COLLECTION);
    let mut images: HashMap<i64, Image> = HashMap::new();
    let mut read = HashSet::new();
    let groups: Vec<&[(f64, f64, f64)]> = centres.chunks(CONES_PER_QUERY).collect();
    for (k, group) in groups.iter().enumerate() {
        let mut region: Option<HpxMoc> = None;
        for &(_, ra, dec) in group.iter() {
            let Ok(cone) = moc_from_cone(ra, dec, FIND_RADIUS_DEG) else {
                return Ok(None);
            };
            region = Some(match region {
                Some(r) => r.or(&cone),
                None => cone,
            });
        }
        let Some(Ok(mut filter)) = region.as_ref().map(moc_hpx_filter) else {
            return Ok(None);
        };
        let until = groups.get(k + 1).map_or(end, |next| next[0].0);
        filter.insert(
            "candidate.jd",
            doc! { "$gte": group[0].0 - SPAN_PAD_DAYS, "$lte": until },
        );
        let mut cursor = alerts
            .find(filter)
            .projection(doc! {
                "_id": 1, "candidate.pid": 1, "candidate.jd": 1, "candidate.exptime": 1,
                "candidate.ra": 1, "candidate.dec": 1, "candidate.field": 1,
                "candidate.rcid": 1, "candidate.fid": 1, "candidate.diffmaglim": 1,
                "candidate.isdiffpos": 1,
            })
            .await?;
        while let Some(alert) = cursor.try_next().await? {
            let (Ok(id), Ok(candidate)) = (alert.get_i64("_id"), alert.get_document("candidate"))
            else {
                continue;
            };
            if !read.insert(id) {
                continue;
            }
            let Some((pid, image)) = image_of(candidate) else {
                continue;
            };
            let image = images.entry(pid).or_insert(image);
            image.member |= members.contains(&id);
            if candidate.get_bool("isdiffpos").unwrap_or(false) {
                if let (Ok(ra), Ok(dec)) = (candidate.get_f64("ra"), candidate.get_f64("dec")) {
                    image.positives.push((ra, dec));
                }
            }
        }
    }

    let images: Vec<Image> = images.into_values().collect();
    Ok(Some(count_images(
        &images,
        first_jd,
        last_jd,
        |jd, band| {
            let (ra, dec) = predict_radec(state, epoch_jd, jd, &ZTF)?;
            let mag = absolute_magnitude - v_offset(band) + magnitude_term(state, epoch_jd, jd)?;
            Some((ra, dec, mag))
        },
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn image(jd: f64, limit: f64, positives: Vec<(f64, f64)>) -> Image {
        Image {
            jd,
            field: 600,
            rcid: 0,
            band: Some('r'),
            limit,
            member: false,
            positives,
        }
    }

    #[test]
    fn test_a_quadrant_holds_the_alerts_it_produced_and_not_its_neighbours() {
        let (ra, dec) = FIELDS[&600];
        let [ew_min, ew_max, ns_min, ns_max] = QUADRANTS[0];
        let inside = (
            ra + (ew_min + ew_max) / 2.0 / dec.to_radians().cos(),
            dec + (ns_min + ns_max) / 2.0,
        );
        assert!(edge_distance_deg(600, 0, inside.0, inside.1).unwrap() > 0.3);
        assert!(edge_distance_deg(600, 63, inside.0, inside.1).unwrap() < 0.0);
        assert!(edge_distance_deg(600, 0, ra, dec).unwrap() < 0.0);
        assert!(edge_distance_deg(99_999, 0, ra, dec).is_none());
    }

    #[test]
    fn test_images_count_where_the_object_should_show() {
        let (ra, dec) = FIELDS[&600];
        let [ew_min, ew_max, ns_min, ns_max] = QUADRANTS[0];
        let at = (
            ra + (ew_min + ew_max) / 2.0 / dec.to_radians().cos(),
            dec + (ns_min + ns_max) / 2.0,
        );
        let images = vec![
            image(2460000.6, 20.5, vec![(at.0 + 1.0 / 3600.0, at.1)]),
            image(2460000.7, 20.5, vec![(at.0 + 0.1, at.1)]),
            image(2460000.8, 19.2, Vec::new()),
            image(2460003.0, 20.5, Vec::new()),
            Image {
                member: true,
                ..image(2460000.9, 20.5, Vec::new())
            },
        ];
        let counts = count_images(&images, 2460000.5, 2460001.0, |_, _| {
            Some((at.0, at.1, 19.0))
        });
        assert_eq!(
            counts,
            ZtfImages {
                expected: 3,
                seen: 2
            }
        );
    }
}
