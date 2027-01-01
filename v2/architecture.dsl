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
            jobImage = container "Job image / scheduled run" "The only production writer. Holds the S3 gateway key. With delegate.mode hf it also holds the launch token and the staging token (ADR-023). Runs under the secret mask." "Python, DuckDB, dbt" {
                runEngine = component "Run engine" "Orders the run: lease, list, fetch, parse, resolve, compute and dbt, checkpoint publish, card limit check, cleanup." "Python"
                adapters = component "Provider adapters + parsers" "Fetch each provider's deliveries and parse them into exact, typed bronze tables." "Python"
                resolver = component "Entity resolution" "Links players, teams, competitions and matches across providers; feeds the review queue." "Python"
                dbtRunner = component "dbt runner" "Builds the silver and gold dbt models, the contract-enforced dimensions, the calc-layer marts (fct_actions, fct_tracking_metrics, ...) and the two workflow views." "dbt, DuckDB"
                catalog = component "Catalog + checkpoint" "Registers files, publishes catalog versions under the single-writer lease, prunes and sweeps." "DuckLake"
                compute = component "Calc-layer compute" "Layered seam between dbt builds: SPADL (5 providers), pitch_control and shape_graphs (one frame build), line_breaking. Skips on the exact input key; stops at its deadline and defers." "Python, silly-kicks, DuckDB"
                delegation = component "Compute delegation" "With delegate.mode hf (off is the default): stages the input of each stale tracking match, starts worker jobs, reads the results and serves one only under a passed comparison (ADR-023)." "Python, huggingface_hub"
                telemetry = component "Telemetry" "OpenTelemetry seam (ADR-009): a span for each run step, compute step, match visit and dbt model build. Its exporter keeps the step rows and the card rows of the run (ADR-012, ADR-019)." "Python, OpenTelemetry"
                publishSink = component "HF publish sink (seam)" "Multi-dataset publish sink DEFINED but UNWIRED this cycle; nothing in the graph reads a published HF artifact (HF is optional)." "Python"
            }
            lakeBucket = container "Lake bucket" "Published data, the DuckLake catalog, config and run records. Local folder or hf://buckets/<ns>/lake." "DuckLake on Parquet" "Database"
            restrictedBucket = container "Restricted bucket" "Bronze and raw files of private matches only. Never shared or made public." "Parquet" "Database"
            controlRepo = container "Lease ledger" "Single-writer lease on the HF lake: a private dataset repo whose head advances only by a parent-matched commit (T6)." "HF dataset repo" "Database"
            stagingBucket = container "Staging bucket" "The one private HF bucket of a lake that delegates computes (ADR-023): copies of the run's own input, the code archive and the result files of the worker jobs. Private, or nothing starts." "HF Storage Bucket, Parquet" "Database"
            workerJob = container "Worker job" "One HF Job of a fan-out (ADR-023): computes the tracking steps of its units, one period of one match each, and writes result files. Holds no token and writes no lake." "Python, silly-kicks, pinned image"
            cli = container "lakehouse CLI" "The install toolkit: init, doctor (19 local and 7 HF checks), status, deploy (a release over SSH, or the HF Spaces), schedule, service, relocate, delegate. Each printed fix runs as written." "Python, argparse"
            wrapper = container "Process wrapper" "python -m lakehouse.mask: loads the credentials file, masks secrets in a rotating log, keeps the web process alive and holds it during a deploy (ADR-021)." "Python"
            credentialsFile = container "Credentials file" "credentials.env in the user config folder, owner-only: one NAME=value line per registry secret. The secret store of a local install." "File" "Database"
            installConfig = container "Install config" "bootstrap.json (the lake's roots) and install.json (the install manifest: roots, mode, tools, task records, deployed build). No secret." "JSON files" "Database"
        }

        pining = softwareSystem "Pining API" "The owner's private data API; lists and serves private-tier provider entries (needs an owner or list-only token)." "External"
        providers = softwareSystem "Provider sources" "StatsBomb, Wyscout, IDSSE, SkillCorner, Gradient Sports: public GitHub, figshare, HF dataset and Drive sources." "External"
        hfPlatform = softwareSystem "Hugging Face platform" "OAuth identity, Spaces runtime, Storage Buckets, the S3 gateway and the Jobs API." "External"
        sillyKicks = softwareSystem "silly-kicks library" "SPADL converters, DFL event shaping, tracking frames, pitch control, shape graphs and line breaking, on a numba or numpy backend; owned upstream, never edited here." "External"

        operator -> opsSpace "Signs in and operates" "HTTPS, websocket"
        viewer -> opsSpace "Views monitoring only" "HTTPS"
        opsSpace -> hfPlatform "OAuth sign-in; triggers/reschedules the Job" "HTTPS, Jobs API"
        opsSpace -> lakeBucket "Reads a local, sha256-checked copy of the published catalog version, and the config; writes config" "HF bucket + HF_TOKEN"
        opsSpace -> jobImage "Run now / schedule triggers the Job; on a local install, Run now starts a run under the wrapper" "HF Jobs API, process"
        jobImage -> providers "Downloads deliveries" "HTTPS"
        jobImage -> pining "Lists and fetches private entries" "HTTPS + token"
        jobImage -> lakeBucket "Writes bronze, catalog, gold marts" "S3 gateway + DuckLake"
        jobImage -> restrictedBucket "Writes private-match files" "S3 gateway"
        jobImage -> controlRepo "Acquires the single-writer lease" "HF commit, parent-matched"
        jobImage -> sillyKicks "Uses silly-kicks for SPADL + tracking math" "Python call"
        jobImage -> stagingBucket "With delegate.mode hf: uploads the input of each stale tracking match and the code archive; reads the results; cleans" "HF Hub API + staging token"
        jobImage -> workerJob "With delegate.mode hf: starts, watches and cancels the jobs of a fan-out" "HF Jobs API + launch token"
        workerJob -> stagingBucket "Reads in/ through a read-only mount; writes its result files to out/" "Bucket mounts, no token"
        workerJob -> sillyKicks "Uses silly-kicks for the tracking math of each unit" "Python call"

        shell -> services "Reads display data; dispatches actions" "Python call"
        shell -> workflows "Renders the AI/ML Workflows page" "Python call"
        workflows -> services "Reads the card records, the detail of a card and the run timeline (WorkflowService)" "Python call"
        services -> schedule "Reads schedule status; applies changes" "Python call"
        schedule -> hfPlatform "Inspect/reschedule/suspend/resume/trigger" "Jobs API"
        services -> lakeBucket "Reads a local, sha256-checked copy of the published catalog version, and the config; writes config" "HF bucket + HF_TOKEN"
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
        compute -> delegation "Asks for the result of each stale match of a tracking step; computes the match itself when the answer is no" "Python call"
        delegation -> stagingBucket "Uploads input and code; reads results; cleans" "HF Hub API + staging token"
        delegation -> workerJob "Starts, watches and cancels the jobs of a fan-out" "HF Jobs API + launch token"
        delegation -> telemetry "Reports each fan-out, job, match and unit, and each failure as one of twelve error kinds" "Python call"
        dbtRunner -> telemetry "Reports each model build" "Python call"
        runEngine -> telemetry "Opens the run-step spans; drains the card rows before each publish" "Python call"
        telemetry -> lakeBucket "Writes ops_card_matches, ops_card_counts, ops_card_runs and the four ops_delegate tables, and the steps and log objects of the run" "DuckLake + objects"
        publishSink -> hfPlatform "Would publish gold datasets (OPTIONAL seam; build deferred)" "HF Hub API"

        operator -> cli "Runs init, doctor, status, deploy and relocate; reads each fix" "Terminal, SSH"
        cli -> installConfig "Writes the bootstrap file and the manifest; reads them for every check" "JSON"
        cli -> lakeBucket "Reads the catalog for status and doctor; takes the lease of a deploy; relocates" "DuckLake"
        cli -> wrapper "Holds the web process for a deploy or a restart" "Hold file"
        cli -> hfPlatform "Deploys the two Spaces and checks them (doctor --hf)" "HF Hub API, deploy token"
        cli -> stagingBucket "doctor --hf checks it (hf.staging); delegate prove stages a proof; delegate purge empties it" "HF Hub API + staging token"
        cli -> workerJob "delegate prove starts the jobs of a proof; delegate purge cancels the jobs of the lake" "HF Jobs API + launch token"
        wrapper -> credentialsFile "Loads the secrets at start; drops them from the child's environment" "File read"
        wrapper -> opsSpace "Starts the web process from the current release and keeps it alive" "Process"
        wrapper -> jobImage "Starts the scheduled run and the Run-button run; logs their output, masked" "Process"

        production = deploymentEnvironment "Hugging Face" {
            deploymentNode "Hugging Face" "The HF platform" "SaaS" {
                deploymentNode "karstenskyt/ops Space" "Docker Space, 1 replica, OAuth" "Docker" {
                    opsInstance = containerInstance opsSpace
                }
                deploymentNode "Scheduled Job (lakehouse-ingest)" "cpu-basic, cron 0 3 * * * UTC, ~--no-concurrency, ~--timeout 21600" "HF Jobs" {
                    jobInstance = containerInstance jobImage
                }
                deploymentNode "Delegation jobs (only with delegate.mode hf)" "cpu-upgrade; at most 12 jobs for a fan-out (max_jobs); two bucket mounts and no token" "HF Jobs" {
                    workerInstance = containerInstance workerJob
                }
                deploymentNode "Staging storage (only with delegate.mode hf)" "One private bucket for the lake, in the namespace that runs the jobs" "HF Storage Bucket" {
                    stagingInstance = containerInstance stagingBucket
                }
                deploymentNode "luxury-lakehouse org storage" "HF Storage Buckets + dataset repo" "AES-256 at rest" {
                    lakeInstance = containerInstance lakeBucket
                    restrictedInstance = containerInstance restrictedBucket
                    controlInstance = containerInstance controlRepo
                }
            }
        }

        local = deploymentEnvironment "Local / Mac" {
            # Each machine is a deployment group, so a model relationship joins instances on the same machine only:
            # the workstation's CLI reaches the install through SSH alone.
            workstationGroup = deploymentGroup "Workstation"
            installGroup = deploymentGroup "Install"
            deploymentNode "Workstation" "A clone of the repo, the hosts file and the workstation's credentials file" "Windows, macOS or Linux; uv" {
                workstationCli = containerInstance cli workstationGroup
                sshClient = infrastructureNode "SSH client" "Key-only; on the install, each tool runs by the absolute path of the manifest" "OpenSSH"
            }
            deploymentNode "Local install" "The Mac Mini, or any macOS, Linux or Windows host; system or user mode" "Python 3.12, uv" {
                deploymentNode "OS service manager" "Runs the nightly run and the web service, each under the wrapper" "launchd, systemd or Task Scheduler" {
                    localWrapper = containerInstance wrapper installGroup
                }
                deploymentNode "Current release" "releases/<v2 tree> with its venv and BUILD.json; the current link names it" "Filesystem" {
                    localOps = containerInstance opsSpace installGroup
                    localJob = containerInstance jobImage installGroup
                    installCli = containerInstance cli installGroup
                }
                deploymentNode "Config folder" "The install's config folder (LAKEHOUSE_CONFIG_DIR)" "Filesystem" {
                    localConfig = containerInstance installConfig installGroup
                }
                deploymentNode "Home folder" "The user config folder on the internal disk (owner decision O4)" "Filesystem" {
                    localCredentials = containerInstance credentialsFile installGroup
                }
                deploymentNode "Lake volume" "A lake folder and a sibling restricted folder" "Filesystem" {
                    localLake = containerInstance lakeBucket installGroup
                    localRestricted = containerInstance restrictedBucket installGroup
                }
            }
            deploymentNode "Hugging Face (only with delegate.mode hf)" "The account that runs the jobs and owns the staging bucket of the install's lake" "SaaS" {
                deploymentNode "Delegation jobs" "cpu-upgrade; at most 12 jobs for a fan-out (max_jobs); two bucket mounts and no token" "HF Jobs" {
                    localWorker = containerInstance workerJob installGroup
                }
                deploymentNode "Staging storage" "One private bucket for the lake" "HF Storage Bucket" {
                    localStaging = containerInstance stagingBucket installGroup
                }
            }
            workstationCli -> sshClient "Sends a release (git archive) and the install's commands" "Process"
            sshClient -> installCli "Runs the unpack, the build, the switch and doctor on the install" "SSH, key-only"
        }
    }

    views {
        systemContext lakehouse "SystemContext" {
            include *
            autoLayout
        }

        container lakehouse "Containers" {
            include *
            autoLayout tb
        }

        component opsSpace "Component_opsSpace" {
            include *
            autoLayout
        }

        component jobImage "Component_jobImage" {
            include *
            autoLayout tb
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

        dynamic lakehouse "Dynamic_delegation" {
            jobImage -> lakeBucket "Plans the stale tracking matches of a step and reads the stored input of each"
            jobImage -> stagingBucket "Uploads the input of each match one time, and the code archive"
            jobImage -> workerJob "Starts the jobs of the fan-out; no job gets a token"
            workerJob -> stagingBucket "Reads its input; writes the result files of each unit, one period of one match"
            jobImage -> stagingBucket "Reads each result whose files have the key and the code id of the run"
            jobImage -> lakeBucket "Compares one match of each class with its own compute; writes the rows; computes itself what no job gave"
            autoLayout
        }

        dynamic lakehouse "Dynamic_deploy" {
            operator -> cli "Runs lakehouse deploy <host> on a workstation"
            cli -> installConfig "Reads the install manifest: tools, roots, deployed build"
            cli -> wrapper "Holds the web process (the hold file)"
            cli -> lakeBucket "Takes the lease in its deploy form; switches current"
            cli -> installConfig "Records the new build, still under the lease"
            wrapper -> opsSpace "After the lease and the hold end, starts the web process again from the new release"
            autoLayout
        }

        deployment lakehouse production "Deployment_HuggingFace" {
            include *
            autoLayout tb
        }

        deployment lakehouse local "Deployment_Local" {
            include *
            autoLayout tb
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
