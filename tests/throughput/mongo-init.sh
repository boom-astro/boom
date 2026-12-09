#!/usr/bin/env bash

# MONGO_BASE_URI (mongodb://user:password@host:port) is set for an external MongoDB.
MONGO_BASE_URI="${MONGO_BASE_URI:-mongodb://mongoadmin:mongoadminsecret@mongo:27017}"
DB_URI="$MONGO_BASE_URI/$DB_NAME?authSource=admin"

if [ "${EXTERNAL_MONGO:-false}" = "true" ]; then
    # The catalogs belong to the external database: check them, never import or drop.
    echo "Using external MongoDB database $DB_NAME; checking crossmatch catalogs: $CROSSMATCH_CATALOGS"
    MISSING=$(mongosh "$DB_URI" --quiet --eval "
        const names = new Set(db.getCollectionNames());
        const bad = [];
        for (const c of '$CROSSMATCH_CATALOGS'.split(',').filter(Boolean)) {
            if (!names.has(c)) { bad.push(c + ' (missing)'); continue; }
            const geo = db.getCollection(c).getIndexes()
                .some(i => i.key['coordinates.radec_geojson'] === '2dsphere');
            if (!geo) bad.push(c + ' (no 2dsphere index)');
        }
        print(bad.join(', '));")
    if [ $? -ne 0 ] || [ -n "$MISSING" ]; then
        echo "Crossmatch catalogs not usable in $DB_NAME: ${MISSING:-could not query}"
        exit 1
    fi
    # Refuse to drop collections holding anything this benchmark did not write.
    FOREIGN=$(mongosh "$DB_URI" --quiet --eval "
        const out = [];
        const nf = db.filters.countDocuments({ user_id: { \$ne: 'benchmarking' } });
        if (nf > 0) out.push(nf + ' filters not owned by the benchmark');
        const na = db.ZTF_alerts.estimatedDocumentCount();
        if (na > ${EXPECTED_ALERTS:-29142}) out.push(na + ' documents in ZTF_alerts');
        print(out.join(', '));")
    if [ $? -ne 0 ] || [ -n "$FOREIGN" ]; then
        echo "Refusing to drop the benchmark collections in $DB_NAME: ${FOREIGN:-could not query}"
        exit 1
    fi
else
NED_EXPECTED_COUNT=2103732

# Only import NED alerts if the collection does not exist or has the wrong count
NED_COLLECTION_NAME="NED"
NED_COLLECTION_EXISTS=$(mongosh "$DB_URI" --quiet --eval "db.getCollectionNames().includes('$NED_COLLECTION_NAME')")
NED_COLLECTION_COUNT=0
if [ "$NED_COLLECTION_EXISTS" = "true" ]; then
    NED_COLLECTION_COUNT=$(mongosh "$DB_URI" --quiet --eval "db.getCollection('$NED_COLLECTION_NAME').countDocuments()")
fi
echo "NED collection exists: $NED_COLLECTION_EXISTS"
echo "NED collection count: $NED_COLLECTION_COUNT (expected $NED_EXPECTED_COUNT)"

if [ "$NED_COLLECTION_EXISTS" = "false" ] || [ "${NED_COLLECTION_COUNT:-0}" -ne "$NED_EXPECTED_COUNT" ]; then
    if [ "$NED_COLLECTION_EXISTS" = "true" ]; then
        echo "NED collection exists but has wrong count ($NED_COLLECTION_COUNT != $NED_EXPECTED_COUNT); dropping and reimporting"
        mongosh "$DB_URI" \
            --quiet --eval "db.$NED_COLLECTION_NAME.drop()"
    fi

    echo "Creating collection $NED_COLLECTION_NAME"
    mongosh "$DB_URI" \
        --eval "db.createCollection('$NED_COLLECTION_NAME')"

    echo "Creating 2d index on coordinates.radec_geojson for $NED_COLLECTION_NAME"
    mongosh "$DB_URI" \
        --eval "db.$NED_COLLECTION_NAME.createIndex({ 'coordinates.radec_geojson': '2dsphere' })"

    echo "Importing NED alerts into $DB_NAME MongoDB database"
    gunzip -kc /BOOM.NED.json.gz | \
        mongoimport \
        "$DB_URI$DB_ADD_URI" \
        --collection $NED_COLLECTION_NAME \
        --jsonArray

    NED_COLLECTION_COUNT=$(mongosh "$DB_URI" --quiet --eval "db.getCollection('$NED_COLLECTION_NAME').countDocuments()")
    if [ "${NED_COLLECTION_COUNT:-0}" -ne "$NED_EXPECTED_COUNT" ]; then
        echo "Failed to import NED alerts: expected $NED_EXPECTED_COUNT documents but got $NED_COLLECTION_COUNT"
        exit 1
    fi
else
    echo "NED alerts already imported with correct count ($NED_COLLECTION_COUNT); skipping import"
fi
fi

# Always drop ZTF_alerts, ZTF_alerts_aux, ZTF_alerts_cutouts, and filters collections
mongosh "$DB_URI" --quiet --eval "
    db.ZTF_alerts.drop();
    db.ZTF_alerts_aux.drop();
    db.ZTF_alerts_cutouts.drop();
    db.filters.drop();"

# A current MPC_orbits keeps the scheduler from holding the workers for an MPCORB download
if [ "${EXTERNAL_MONGO:-false}" = "true" ]; then
    # Real orbits stay; a stale set means the scheduler refreshes them inside the timed run.
    MPC_AGE_HOURS=$(mongosh "$DB_URI" --quiet --eval "
        const d = db.MPC_orbits.find({}, { updated_at: 1 }).sort({ updated_at: -1 }).limit(1).toArray()[0];
        print(d && d.updated_at ? ((Date.now() / 1000 - d.updated_at) / 3600).toFixed(1) : 'missing');")
    echo "MPC_orbits is $MPC_AGE_HOURS hours old (the scheduler refreshes it after 24)"
else
mongosh "$DB_URI" --quiet --eval "
    db.MPC_orbits.drop();
    db.MPC_orbits.insertOne({ _id: 'throughput-benchmark', updated_at: Double(Date.now() / 1000) });"
fi

# add the filters table with an index on filter_id
mongosh "$DB_URI" \
    --eval "db.createCollection('filters'); db.filters.createIndex({ filter_id: 1 })"

N_FILTERS=25

# have a function to randomly generate a UUID
generate_uuid() {
    cat /proc/sys/kernel/random/uuid
}

# ingest N_FILTERS copies of the cats150 filter into filters collection
echo "Ingesting $N_FILTERS copies of the cats150 filter into filters collection"
for i in $(seq 1 $N_FILTERS); do
    echo "Inserting cats150 filter with filter_id $i into filters collection"
    # the file contains one document, so we read and edit the filter _id field
    EDITED_FILTER_CONTENT=$(jq --arg id "$(generate_uuid)" '._id = $id' /cats150.filter.json)
    # also edit the name field to be "cats150_$i"
    EDITED_FILTER_CONTENT=$(echo "$EDITED_FILTER_CONTENT" | jq --arg name "cats150_$i" '.name = $name')
    ADDED=$(mongosh "$DB_URI" \
        --eval "db.filters.insertOne($EDITED_FILTER_CONTENT)")
    if [ $? -ne 0 ]; then
        echo "Failed to insert filter with filter_id $i: $ADDED"
        exit 1
    fi
done

# Now we load the ZTF_alerts_aux table with the history of every object detected on the night
echo "Loading ZTF_alerts_aux collection from archive into $DB_NAME"
mongorestore --uri="$MONGO_BASE_URI/?authSource=admin" \
    --gzip \
    --archive=/boom_throughput.ZTF_alerts_aux.dump.gz \
    --nsInclude='boom_throughput.ZTF_alerts_aux' \
    --nsFrom='boom_throughput.ZTF_alerts_aux' \
    --nsTo="$DB_NAME.ZTF_alerts_aux"
mongosh "$DB_URI" \
    --eval "db.ZTF_alerts_aux.createIndex({ 'coordinates.radec_geojson': '2dsphere' })"

# verify that we have the expected number of documents in the ZTF_alerts_aux collection
# Empty accepts any non-empty restore, for a dump whose count is not yet known.
EXPECTED_AUX_ALERTS=${EXPECTED_AUX_ALERTS-27948}
ACTUAL_AUX_ALERTS=$(mongosh "$DB_URI" --quiet --eval "db.getSiblingDB('$DB_NAME').ZTF_alerts_aux.countDocuments()")
if [ "${ACTUAL_AUX_ALERTS:-0}" -eq 0 ] || { [ -n "$EXPECTED_AUX_ALERTS" ] && [ "$ACTUAL_AUX_ALERTS" -ne "$EXPECTED_AUX_ALERTS" ]; }; then
    echo "Expected $EXPECTED_AUX_ALERTS documents in ZTF_alerts_aux collection, but found $ACTUAL_AUX_ALERTS"
    exit 1
else
    echo "Successfully loaded ZTF_alerts_aux collection with $ACTUAL_AUX_ALERTS documents"
fi

echo "MongoDB initialization script completed successfully"
exit 0
