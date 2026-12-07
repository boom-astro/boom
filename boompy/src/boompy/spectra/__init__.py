"""Producers for BOOM's spectroscopic surveys (FRITZ, DESI, SDSS, LAMOST,
FOURMOST).

Each spectrum becomes one Avro event (`alert.avsc`, a copy of
`schemas/spectra/0.1/boom.spectra.alert.avsc`) on the `<survey>_spectra` topic,
which BOOM's Kafka consumer reads like any other survey stream.
"""
