import hail as hl

# Initialize Hail without SparkContext
hl.init(default_reference="GRCh38")

# Define paths
vcf_path = "vcfs/VCQQBJ_annotated.vcf"
output_path = "output_variants.csv"

# Read VCF file
print("Reading VCF file...")
vcf = hl.import_vcf(vcf_path, force_bgz=True)

# Show basic info
print("VCF info:")
vcf.describe()

# Convert to table
print("Converting to table...")
table = vcf.rows()

# Select relevant columns
transformed_table = table.select(
    chrom=table.locus.contig,
    pos=table.locus.position,
    ref=table.alleles[0],
    alt=table.alleles[1],
    qual=table.qual,
    filters=table.filters
)

# Show schema and count
print("Table schema:")
transformed_table.describe()

variant_count = transformed_table.count()
print(f"Number of variants: {variant_count}")

# Coalesce to 1 partition and export as single CSV
print("Exporting as CSV...")
transformed_table = transformed_table.repartition(1)
transformed_table.export(output_path, header=True)

print(f"Transformation complete! Output saved to: {output_path}")

# Show preview
print("Preview of data:")
transformed_table.show(5)

# Stop Hail
hl.stop()