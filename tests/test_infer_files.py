import pytest

from latch.types.file import LatchFile
from latch_cli.snakemake.config.utils import parse_type


@pytest.mark.parametrize("value", ["samples.tsv", "data/reads.fastq.gz"])
def test_infers_file_from_extension(value: str):
    assert parse_type(value, infer_files=True) is LatchFile


@pytest.mark.parametrize("value", ["star", "counts", "gatk-haplotypecaller", "csv"])
def test_string_without_extension_is_not_a_file(value: str):
    assert parse_type(value, infer_files=True) is str
