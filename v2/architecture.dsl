workspace "Luxury Lakehouse v2" "Serverless soccer-data lakehouse (DuckDB + DuckLake) with a Hugging Face operator app and a scheduled ingest Job." {

    model {
        operator = person "Operator" "Signs in with Hugging Face OAuth (allow-list) to run ingests, edit filters, review links and manage the schedule."
        viewer = person "Public viewer" "Anonymous visitor; may view only the monitoring page (spend and layer dependencies, no match identity)."

        lakehouse = softwareSystem "Lakehouse v2" "Ingests open soccer data into a local or HF lake, links entities across providers and publishes gold dbt marts." {
            opsSpace = container "Ops Space" "Taipy operator app; a socket app at / behind HF OAuth. Holds the lake-only data token and a confined job-control token (ADR-014)." "Python, Taipy, Flask" {
                shell = component "UI shell + template" "Builds each page from a PageConfig: stats bar, sections, cell marks, content frames (ADR-016); one by-name on_change dispatcher (ADR-015); reaches the lake only via services." "Python"
                services = component "Services layer" "Settings, Modules, Filters, Runs, Review, Schedule, Workflows, reading through one kept catalog reader. The only path from the UI to the lake (import-linter)." "Python"
                schedule = component "HfJobsSchedule" "Reads LAKEHOUSE_HF_JOBS_TOKEN only here; inspects/reschedules/suspends/resumes/triggers the HF scheduled job." "Python, huggingface_hub"
                auth = component "Web auth + sessions" "HF OAuth sign-in (https callback), allow-list, login registry, per-socket principal." "Python, authlib, Flask"
                workflows = component "AI/ML Workflows page" "Shows what each calc-layer card did in its last run: state, times, cost estimate and limits. Graph, timeline and charts are static SVG in iframes (ADR-016, ADR-019). Operator-only." "Python, Taipy, SVG"
            }
            jobImage = container "Job image / scheduled run" "The only production writer. Holds the S3 gateway key. Runs under the secret mask." "Python, DuckDB, dbt" {
                runEngine = component "Run engine" "Orders the run: lease, list, fetch, parse, resolve, compute and dbt, checkpoint publish, card limit check, cleanup." "Python"
                adapters = component "Provider adapters + parsers" "Fetch each provider's deliveries and parse them into exact, typed bronze tables." "Python"
                resolver = component "Entity resolution" "Links players, teams, competitions and matches across providers; feeds the review queue." "Python"
                dbtRunner = component "dbt runner" "Builds the silver and gold dbt models, the contract-enforced dimensions, the calc-layer marts (fct_actions, fct_tracking_metrics, ...) and the two workflow views." "dbt, DuckDB"
                catalog = component "Catalog + checkpoint" "Registers files, publishes catalog versions under the single-writer lease, prunes and sweeps." "DuckLake"
                compute = component "Calc-layer compute" "Layered seam between dbt builds: SPADL (5 providers), pitch_control and shape_graphs (one frame build), line_breaking. Skips on the exact input key; stops at its deadline and defers." "Python, silly-kicks, DuckDB"
                telemetry = component "Telemetry" "OpenTelemetry seam (ADR-009): a span for each run step, compute step, match visit and dbt model build. Its exporter keeps the step rows and the card rows of the run (ADR-012, ADR-019)." "Python, OpenTelemetry"
                publishSink = component "HF publish sink (seam)" "Multi-dataset publish sink DEFINED but UNWIRED this cycle; nothing in the graph reads a published HF artifact (HF is optional)." "Python"
            }
            lakeBucket = container "Lake bucket" "Published data, the DuckLake catalog, config and run records. Local folder or hf://buckets/<ns>/lake." "DuckLake on Parquet" "Database"
            restrictedBucket = container "Restricted bucket" "Bronze and raw files of private matches only. Never shared or made public." "Parquet" "Database"
            controlRepo = container "Lease ledger" "Single-writer lease on the HF lake: a private dataset repo whose head advances only by a parent-matched commit (T6)." "HF dataset repo" "Database"
        }

        pining = softwareSystem "Pining API" "The owner's private data API; lists and serves private-tier provider entries (needs an owner or list-only token)." "External"
        providers = softwareSystem "Provider sources" "StatsBomb, Wyscout, IDSSE, SkillCorner, Gradient Sports: public GitHub, figshare, HF dataset and Drive sources." "External"
        hfPlatform = softwareSystem "Hugging Face platform" "OAuth identity, Spaces runtime, Storage Buckets, the S3 gateway and the Jobs API." "External"
        sillyKicks = softwareSystem "silly-kicks library" "SPADL converters, DFL event shaping, tracking frames, pitch control, shape graphs and line breaking, on a numba or numpy backend; owned upstream, never edited here." "External"

        operator -> opsSpace "Signs in and operates" "HTTPS, websocket"
        viewer -> opsSpace "Views monitoring only" "HTTPS"
        opsSpace -> hfPlatform "OAuth sign-in; triggers/reschedules the Job" "HTTPS, Jobs API"
        opsSpace -> lakeBucket "Reads a local, sha256-checked copy of the published catalog version, and the config; writes config" "hf:// + HF_TOKEN"
        opsSpace -> jobImage "Run now / schedule triggers the Job" "HF Jobs API"
        jobImage -> providers "Downloads deliveries" "HTTPS"
        jobImage -> pining "Lists and fetches private entries" "HTTPS + token"
        jobImage -> lakeBucket "Writes bronze, catalog, gold marts" "S3 gateway + DuckLake"
        jobImage -> restrictedBucket "Writes private-match files" "S3 gateway"
        jobImage -> controlRepo "Acquires the single-writer lease" "HF commit, parent-matched"
        jobImage -> sillyKicks "Uses silly-kicks for SPADL + tracking math" "Python call"

        shell -> services "Reads display data; dispatches actions" "Python call"
        shell -> workflows "Renders the AI/ML Workflows page" "Python call"
        workflows -> services "Reads the card records, the detail of a card and the run timeline (WorkflowService)" "Python call"
        services -> schedule "Reads schedule status; applies changes" "Python call"
        schedule -> hfPlatform "Inspect/reschedule/suspend/resume/trigger" "Jobs API"
        services -> lakeBucket "Reads a local, sha256-checked copy of the published catalog version, and the config; writes config" "hf:// + HF_TOKEN"
        auth -> hfPlatform "OAuth authorization-code flow" "HTTPS"

        runEngine -> adapters "Fetches and parses each module" "Python call"
        runEngine -> resolver "Links entities after bronze" "Python call"
        runEngine -> dbtRunner "Builds the gold marts" "Python call"
        runEngine -> catalog "Publishes catalog versions under the lease" "Python call"
        adapters -> restrictedBucket "Writes private-match bronze" "S3 gateway"
        catalog -> lakeBucket "Registers files; publishes versions" "DuckLake"
        catalog -> controlRepo "Holds the single-writer lease" "HF commit"
        runEngine -> compute "Runs the layered compute seam (layer 1 + layer 2) between dbt builds" "Python call"
        compute -> sillyKicks "SPADL + tracking math" "Python call"
        compute -> lakeBucket "Writes compute bronze (spadl_actions, pitch_control_values, shape_graph_labels, line_breaking_results)" "DuckLake"
        compute -> telemetry "Reports each step and each match visit: the time parts, the item counts and the result of each card" "Python call"
        dbtRunner -> telemetry "Reports each model build" "Python call"
        runEngine -> telemetry "Opens the run-step spans; drains the card rows before each publish" "Python call"
        telemetry -> lakeBucket "Writes ops_card_matches, ops_card_counts and ops_card_runs, and the steps and log objects of the run" "DuckLake + objects"
        publishSink -> hfPlatform "Would publish gold datasets (OPTIONAL seam; build deferred)" "HF Hub API"

        production = deploymentEnvironment "Hugging Face" {
            deploymentNode "Hugging Face" "The HF platform" "SaaS" {
                deploymentNode "karstenskyt/ops Space" "Docker Space, 1 replica, OAuth" "Docker" {
                    opsInstance = containerInstance opsSpace
                }
                deploymentNode "Scheduled Job (lakehouse-ingest)" "cpu-basic, cron 0 3 * * * UTC, --no-concurrency, --timeout 21600" "HF Jobs" {
                    jobInstance = containerInstance jobImage
                }
                deploymentNode "luxury-lakehouse org storage" "HF Storage Buckets + dataset repo" "AES-256 at rest" {
                    lakeInstance = containerInstance lakeBucket
                    restrictedInstance = containerInstance restrictedBucket
                    controlInstance = containerInstance controlRepo
                }
            }
        }

        local = deploymentEnvironment "Local / Mac" {
            deploymentNode "Operator machine (Windows / macOS / Linux)" "uv-run CLI and local Taipy app; native OS scheduled task" "uv, Python 3.12" {
                localOps = containerInstance opsSpace
                localJob = containerInstance jobImage
                deploymentNode "Local disk" "A lake folder and a sibling restricted folder" "Filesystem" {
                    localLake = containerInstance lakeBucket
                    localRestricted = containerInstance restrictedBucket
                }
            }
        }
    }

    views {
        systemContext lakehouse "SystemContext" {
            include *
            autoLayout
        }

        container lakehouse "Containers" {
            include *
            autoLayout
        }

        component opsSpace "Component_opsSpace" {
            include *
            autoLayout
        }

        component jobImage "Component_jobImage" {
            include *
            autoLayout
        }

        dynamic lakehouse "Dynamic_run" {
            operator -> opsSpace "Clicks Run now (or the schedule fires)"
            opsSpace -> hfPlatform "Triggers the scheduled Job"
            jobImage -> controlRepo "Acquires the single-writer lease"
            jobImage -> providers "Downloads what changed"
            jobImage -> pining "Lists and fetches private entries"
            jobImage -> restrictedBucket "Writes private-match files"
            jobImage -> lakeBucket "Writes bronze and the card rows, builds dbt marts, publishes a catalog version"
            opsSpace -> lakeBucket "Reads the new catalog for the Runs, Monitoring and Workflows pages"
            autoLayout
        }

        deployment lakehouse production "Deployment_HuggingFace" {
            include *
            autoLayout
        }

        deployment lakehouse local "Deployment_Local" {
            include *
            autoLayout
        }

        styles {
            element "Person" {
                shape Person
                background #08427B
                color #ffffff
            }
            element "Software System" {
                background #1168BD
                color #ffffff
            }
            element "External" {
                background #999999
                color #ffffff
            }
            element "Container" {
                background #438DD5
                color #ffffff
            }
            element "Database" {
                shape Cylinder
            }
            element "Component" {
                background #85BBF0
                color #000000
            }
            relationship "Relationship" {
                color #707070
            }
        }
    }

}
