HF_DATASET ?= elifepathways/sciencebeam-v2-benchmarking

# Xet's cas::get_reconstruction returns 416 Range Not Satisfiable partway through some
# of this repo's larger Parquet files and then wedges the transfer instead of failing.
# Plain HTTP has no such problem, so force it. Remove once hf_xet handles these files.
export HF_HUB_DISABLE_XET = 1
# Fail a stalled read instead of blocking forever, so retries can actually fire.
export HF_HUB_DOWNLOAD_TIMEOUT = 30

# All dataset content stays under DATA_DIR, which is gitignored - the dataset is
# private and must never be committed. INPUT_DIR holds pristine downloads (backup);
# everything generated goes under OUTPUT_DIR.
DATA_DIR ?= ./data
INPUT_DIR ?= $(DATA_DIR)/input
OUTPUT_DIR ?= $(DATA_DIR)/output
SPLIT_OUTPUT_DIR ?= $(OUTPUT_DIR)/splits
MIGRATE_DIR ?= $(OUTPUT_DIR)/migrated
CORPUS_OUTPUT_DIR ?= $(OUTPUT_DIR)/archive-cut
REMOVE_DIR ?= $(OUTPUT_DIR)/removed
# Pristine snapshot of the Hub before removal - NOT INPUT_DIR, which is the
# pre-migration backup and carries the legacy schema for the same file names.
REMOVE_INPUT_DIR ?= $(DATA_DIR)/input-current
# The manual-review verdicts. They judge identifiable third-party articles, so like
# the dataset itself they stay under DATA_DIR and are never committed.
REMOVALS_DIR ?= $(DATA_DIR)/removals
# Licence findings come from the articles' own published statements, so unlike the
# review verdicts they are not private to the dataset and are committed.
LICENCE_REPORTS_DIR ?= ./sciencebeam_dataset_builder/dataset/license/reports

.PHONY: install lint format test typecheck \
	explore-scielo-preprints-jats \
	hf-login hf-logout \
	scielo-preprints-retrieve scielo-preprints-metadata scielo-preprints-split \
	scielo-preprints-hf-dataset scielo-preprints-upload-to-hf biorxiv-jats-upload-to-hf \
	pmc-french-retrieve pmc-french-build \
	split-parquet dataset-card dataset-card-upload \
	migrate-dry-run migrate verify migrate-upload \
	remove-dry-run remove verify-removal remove-upload \
	licence-audit \
	archive-cut archive-cut-render archive-cut-publish \
	corpus-create-repo corpus-create-all-repos corpus-build corpus-build-upload \
	change-ui corpus-change corpus-history corpus-card

install:
	uv sync --frozen

lint:
	uv run ruff check .
	uv run ruff format --check .
	uv run pylint sciencebeam_dataset_builder notebooks
	uv run mypy sciencebeam_dataset_builder notebooks

typecheck:
	uv run mypy sciencebeam_dataset_builder notebooks

format:
	uv run ruff format .
	uv run ruff check --fix .

test:
	uv run pytest

explore-scielo-preprints-jats:
	uv run python notebooks/explore_scielo_preprints_jats.py

hf-login:
	uv run hf auth login

hf-logout:
	uv run hf auth logout

scielo-preprints-retrieve:
	uv run -m sciencebeam_dataset_builder.scielo_preprints.retrieve_cli \
		$(OUTPUT_DIR) $(RUN_ARGS)

scielo-preprints-metadata:
	uv run -m sciencebeam_dataset_builder.scielo_preprints.metadata_cli \
		$(OUTPUT_DIR)/scielo-preprints $(OUTPUT_DIR)/scielo-preprints-metadata.jsonl

scielo-preprints-split:
	uv run -m sciencebeam_dataset_builder.scielo_preprints.split_cli \
		$(OUTPUT_DIR)/scielo-preprints-metadata.jsonl \
		$(OUTPUT_DIR)/scielo-preprints-split.csv $(SPLIT_ARGS)

scielo-preprints-hf-dataset:
	uv run -m sciencebeam_dataset_builder.scielo_preprints.hf_dataset_cli \
		$(OUTPUT_DIR)/scielo-preprints \
		$(OUTPUT_DIR)/scielo-preprints-split.csv \
		$(OUTPUT_DIR)/scielo-preprints-metadata.jsonl \
		$(OUTPUT_DIR)/scielo-preprints-hf-dataset $(RUN_ARGS)

# French-language CC BY / CC0 articles from PMC's open data on AWS, JATS + PDF.
# Resumable; RUN_ARGS="--limit 20" for a trial run.
pmc-french-retrieve:
	uv run -m sciencebeam_dataset_builder.pmc_french.retrieve_cli \
		$(OUTPUT_DIR)/pmc-french $(RUN_ARGS)

# Build the open and restricted releases from what pmc-french-retrieve downloaded,
# locally only, with import-report.csv listing every article's decision.
pmc-french-build:
	uv run -m sciencebeam_dataset_builder.pmc_french.build_cli \
		$(OUTPUT_DIR)/pmc-french $(RUN_ARGS)

# Everything corpus-specific arrives via CONFIG, so no repo id, stratum value or
# count belongs in this file. Pass extra flags through RUN_ARGS, e.g. --plan-only.
archive-cut:
	uv run -m sciencebeam_dataset_builder.archive_cut.cut_cli \
		$(CONFIG) $(CORPUS_OUTPUT_DIR) $(RUN_ARGS)

# Needs LibreOffice on PATH, which is why it is a step of its own.
archive-cut-render:
	uv run -m sciencebeam_dataset_builder.archive_cut.render_cli \
		$(CORPUS_OUTPUT_DIR) $(RUN_ARGS)

archive-cut-publish:
	uv run -m sciencebeam_dataset_builder.archive_cut.publish_cli \
		$(CORPUS_OUTPUT_DIR) $(RUN_ARGS)

# Split one source's Parquet files into train/validation/test.
# SOURCE is required, e.g. `make split-parquet SOURCE=biorxiv`.
split-parquet:
	uv run -m sciencebeam_dataset_builder.dataset.split_parquet_cli \
		--input-dir $(INPUT_DIR) \
		--output-dir $(SPLIT_OUTPUT_DIR) \
		--source $(SOURCE) $(RUN_ARGS)

# Regenerate the Hub dataset card from the canonical schema + docs/dataset-card-body.md.
dataset-card:
	uv run -m sciencebeam_dataset_builder.dataset.card_cli $(OUTPUT_DIR)/README.md

dataset-card-upload:
	uv run -m sciencebeam_dataset_builder.dataset.card_cli $(OUTPUT_DIR)/README.md \
		--repo-id $(HF_DATASET) --upload

# Bring the published subsets onto the canonical schema. Inspect, then upload.
migrate-dry-run:
	uv run -m sciencebeam_dataset_builder.dataset.migrate_cli $(MIGRATE_DIR) \
		--input-dir $(INPUT_DIR) --repo-id $(HF_DATASET) --dry-run $(RUN_ARGS)

migrate:
	uv run -m sciencebeam_dataset_builder.dataset.migrate_cli $(MIGRATE_DIR) \
		--input-dir $(INPUT_DIR) --repo-id $(HF_DATASET) $(RUN_ARGS)

# Prove the migration preserved the data, offline, before anything is uploaded.
verify:
	uv run -m sciencebeam_dataset_builder.dataset.verify_cli \
		--input-dir $(INPUT_DIR) --output-dir $(MIGRATE_DIR) $(RUN_ARGS)

migrate-upload:
	uv run -m sciencebeam_dataset_builder.dataset.migrate_cli $(MIGRATE_DIR) \
		--input-dir $(INPUT_DIR) --repo-id $(HF_DATASET) --upload $(RUN_ARGS)

# Delete the manually reviewed documents listed in $(REMOVALS_DIR)/*.csv. Inspect, verify,
# then upload. REMOVE_INPUT_DIR is a snapshot of the Hub as it stands before removal;
# it is deliberately not INPUT_DIR, which holds the pre-migration backup.
remove-dry-run:
	uv run -m sciencebeam_dataset_builder.dataset.removal.remove_cli $(REMOVE_DIR) \
		--input-dir $(REMOVE_INPUT_DIR) --removals-dir $(REMOVALS_DIR) \
		--repo-id $(HF_DATASET) --dry-run $(RUN_ARGS)

remove:
	uv run -m sciencebeam_dataset_builder.dataset.removal.remove_cli $(REMOVE_DIR) \
		--input-dir $(REMOVE_INPUT_DIR) --removals-dir $(REMOVALS_DIR) \
		--repo-id $(HF_DATASET) $(RUN_ARGS)

# Prove the removal deleted exactly the listed rows, offline, before anything is uploaded.
verify-removal:
	uv run -m sciencebeam_dataset_builder.dataset.removal.verify_cli \
		--input-dir $(REMOVE_INPUT_DIR) --output-dir $(REMOVE_DIR) \
		--removals-dir $(REMOVALS_DIR) $(RUN_ARGS)

remove-upload:
	uv run -m sciencebeam_dataset_builder.dataset.removal.remove_cli $(REMOVE_DIR) \
		--input-dir $(REMOVE_INPUT_DIR) --repo-id $(HF_DATASET) --upload $(RUN_ARGS)

# Derive every document's licence from the stored xml and report what it permits for
# training. Offline, reads no PDFs, uploads nothing. Audits the newest dated snapshot
# under DATA_DIR unless RUN_ARGS names another with --dataset-dir.
licence-audit:
	uv run -m sciencebeam_dataset_builder.dataset.license.audit_cli \
		--data-dir $(DATA_DIR) --output-dir $(LICENCE_REPORTS_DIR) $(RUN_ARGS)

scielo-preprints-upload-to-hf:
	uv run hf upload $(HF_DATASET) \
		$(OUTPUT_DIR)/scielo-preprints-hf-dataset \
		scielo-preprints-jats \
		--type dataset


biorxiv-jats-upload-to-hf:
	uv run hf upload $(HF_DATASET) \
		$(OUTPUT_DIR)/biorxiv-jats-hf-dataset \
		biorxiv-jats \
		--type dataset

# Create one corpus repo, private, and upload its generated card.
# CORPUS and TIER are required, e.g. `make corpus-create-repo CORPUS=biorxiv TIER=open`.
# Creating a repo is reversible and never makes anything public on its own.
corpus-create-repo:
	uv run -m sciencebeam_dataset_builder.corpus.create_repo_cli \
		--corpus $(CORPUS) --tier $(TIER) $(RUN_ARGS)

# Create every repo the registry declares, private, each with its generated card.
corpus-create-all-repos:
	uv run -m sciencebeam_dataset_builder.corpus.create_repo_cli --all $(RUN_ARGS)

# Build one corpus/tier's first release from the real snapshot under DATA_DIR, locally
# only. Once a repo has a release, documents are added through the change UI instead.
# CORPUS and TIER are required, e.g. `make corpus-build CORPUS=biorxiv TIER=open`.
corpus-build:
	uv run -m sciencebeam_dataset_builder.corpus.build_cli \
		--corpus $(CORPUS) --tier $(TIER) --data-dir $(DATA_DIR) $(RUN_ARGS)

# As corpus-build, then upload the checked local result to the Hub.
corpus-build-upload:
	uv run -m sciencebeam_dataset_builder.corpus.build_cli \
		--corpus $(CORPUS) --tier $(TIER) --data-dir $(DATA_DIR) --upload $(RUN_ARGS)

# The ScienceBeam Dataset Change UI on http://127.0.0.1:8765, proposing changes as Hub pull
# requests with HF_TOKEN or the saved login. RUN_ARGS="--local-dir $(OUTPUT_DIR)/corpus-build"
# previews against the local build instead, with submitting switched off.
change-ui:
	uv run -m sciencebeam_dataset_builder.corpus.change_ui $(RUN_ARGS)

# What one corpus/tier has merged but not released, and the version it needs.
# RUN_ARGS="--version v2.0.0" writes that release locally, for checking before upload.
corpus-change:
	uv run -m sciencebeam_dataset_builder.corpus.change_cli \
		--corpus $(CORPUS) --tier $(TIER) $(RUN_ARGS)

# The history an open repo still holds, and the pull request refs to delete on the website
# before it goes public. RUN_ARGS="--version v2.0.0 --squash" then squashes main to one
# commit tagged with that release, keeping its files as they are. It cannot be undone.
corpus-history:
	uv run -m sciencebeam_dataset_builder.corpus.history_cli \
		--corpus $(CORPUS) --tier $(TIER) $(RUN_ARGS)

# How a corpus repo's generated files on the Hub - the card and, for an open repo,
# attributions.csv - differ from the ones its latest release gives. RUN_ARGS="--upload"
# commits the ones that differ to main, without making a release.
corpus-card:
	uv run -m sciencebeam_dataset_builder.corpus.card_cli \
		--corpus $(CORPUS) --tier $(TIER) $(RUN_ARGS)
