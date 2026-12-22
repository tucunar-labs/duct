# Backlog de Duct

Única fuente de estado del proyecto. Las decisiones viven en `docs/adr/`; aquí solo va
qué falta, en orden. Al terminar algo se marca `[x]` con la evidencia (comando o test).

## Objetivo

**Norte:** reemplazo FOSS completo de Databricks, local-first, en un solo binario.

**Meta actual — v0.1 "lake local de punta a punta":** en una máquina limpia, con solo el
binario `duct`:

1. `duct init demo` crea un proyecto con catálogo SQLite y `./lake`.
2. `duct ingest` carga un CSV y una tabla de Postgres (ODBC) a Bronze.
3. `duct run` ejecuta un pipeline SQL Bronze → Silver → Gold con una `EXPECT` que falla y
   otra que descarta filas.
4. `duct serve` permite consultar Gold desde `psql` y desde DBeaver, como un rol con un
   filtro por fila, y no permite ver la tabla base.
5. La web muestra el catálogo y el resultado de una consulta.

Hecho = los cinco pasos corren en `examples/demo/` como test e2e en CI.

## M0 — Fundaciones

- [x] Diseño por capas en `docs/adr/` (0001–0015). Evidencia: 15 ADRs.
- [x] Esqueleto Go: `core/contract/v1` (Arrow), `core/registry`, `cmd/duct`, módulo
      `channel-webhook`. Evidencia: `just check` verde.
- [x] SDK Python `duct-data`. Evidencia: ruff, pyright strict, 12 tests.
- [x] Herramientas con mise, depguard probado, hook de lefthook. Podman rootless + socket.
- [x] Primer commit (`e498071`).
- [x] Repos privados `alonsoburon/duct` y `alonsoburon/duckgres` (rama `duct`); CI verde
      (`check` + `e2e`, con deploy key de solo lectura al fork y Postgres como servicio).
- [ ] Probar los supuestos de riesgo antes de construir encima:
  - [x] `duckdb-go` + DuckLake con catálogo SQLite. Evidencia: e2e en `cmd/duct`.
    Base: **DuckDB 1.5.6**; la línea 2.0 de duckdb-go aún no carga `ducklake` (ADR 0002).
  - [x] Ídem con catálogo Postgres. Evidencia: `test/integration/catalog_postgres_test.go`.
  - [ ] Acelerar la suite de `cmd/duct` (~5 min local, ~8 min en CI de 2 núcleos): `t.Parallel()` en los e2e independientes, un binario compartido por paquete y mover los más pesados a `test/e2e`.
    Avance (2026-12-22): `t.Parallel()` en los 5 tests de notebooks sin estado global (`TestNotebooksConsole`, `TestNotebooksIdle`, `TestNotebooksOrigin`, `TestNotebooksAuthorTrust`, `TestNotebooksSandboxWriteIsAttributed`), en `TestE2EBackupEncrypted` (extrayendo `TestBackupIdentityEnv` para `DUCT_BACKUP_IDENTITY`) y en los subtests `plain`/`age` de `TestE2ERestoreTables` y `TestE2EBackupEncryptedLake`; `test/e2e/demo_test.go` ahora reutiliza `ductBinary(t)`. Evidencia: `cmd/duct` con `-tags "duckdb_arrow ducttest" -short -parallel 4` bajó de 388,06 s a 245,57 s (fase serial: 142,6 s → 29,6 s; `TestE2EShare` corrió en 36,6 s en la corrida posterior). Falta: mover los e2e más pesados a `test/e2e` y los 6 tests seriales restantes que usan `t.Setenv`/`t.Chdir`.
- [ ] Subir a DuckDB 2.0 cuando duckdb-go publique un tag con extensiones compatibles.
  - [x] DuckLake sobre RustFS con DuckDB bloqueado + STS por prefijo. Evidencia: ADR 0007
    (huecos: extensión sqlite y `CREATE SECRET` → filtro de sentencias obligatorio).
  - [x] duckgres sirve DuckLake; psql/psycopg/JDBC funcionan con fallos acotados. Evidencia:
    ADR 0008 (fork con `replace`, parches listados).
  - [x] marimo 0.25.1 con DuckDB 2.0 dev (Python). Evidencia: ADR 0006 (ojo WebSocket).

## M1 — Lake local

- [x] Módulo `engine-duckdb` + contrato `Engine`: extensiones, `ATTACH` DuckLake, modo
      bloqueado. Evidencia: tests del módulo; `duct query --locked` niega `read_csv('/etc/passwd')`.
- [x] `duct init`: `duct.toml`, catálogo SQLite con WAL y `busy_timeout`, `.gitignore`;
      rechaza NFS/SMB/sshfs y carpetas sincronizadas (`--force`). Evidencia: tests `core/project`.
- [x] `duct query "SQL"` (`--format table|csv|json`, `--locked`). Evidencia: e2e.
- [x] Tablas `duct_*` en `.duct/duct.sqlite` + `duct migrate` idempotente. Evidencia: e2e.
- [x] `duct gc`: flush de inlining, `ducklake_rewrite_data_files` (en `InTx`, `--delete-threshold`, por defecto `0.95`),
      merge, expire, cleanup, huérfanos, checkpoint WAL. Evidencia: `TestGCValidation`,
      `TestGCOptionsOrderAndRewriteStats`, `TestE2ELocalLake`, `TestE2EGCRewriteDataFiles`.

## M2 — Ingesta

- [x] `Source` CSV/Parquet/JSON (DuckDB nativo) → Bronze, full e incremental, evolución de
      esquema. Evidencia: e2e en `cmd/duct/ingest_test.go`.
- [x] `Source` ODBC (`odbc_scanner`, core) incremental por marca de agua en
      `duct_ingest_state`. Evidencia: `test/integration/odbc_postgres_test.go` (Postgres 17 en
      Podman: 2 → 1 → 0 filas). Ojo: filtro `>` pierde filas con marca igual que llegan tarde.
- [x] `source-bento` embebido para REST (solo `components/pure` e `io`; +30 MB al binario).
      Evidencia: e2e con httptest. Usar `generate` + procesador `http` (el input `http_client`
      no termina).

## M3 — Pipelines

- [x] Parser de `CREATE MATERIALIZED VIEW` / `CREATE STREAMING TABLE` / `CONSTRAINT … EXPECT`.
      Evidencia: golden tests en `core/pipeline/testdata/parse/`.
- [x] Grafo de dependencias con `json_serialize_sql` (ciclos, upstream, `--only`).
- [x] `duct run`: refresco completo en orden, `FAIL UPDATE` conserva versión previa y salta
      downstream, `DROP ROW` filtra y cuenta; historial en `duct_pipeline_runs`. Evidencia:
      `cmd/duct/run_test.go`. (La evaluación única del SELECT ya está hecha en v0.1: `TestRefreshEvaluatesOnce`, PASS 1,98 s.)

## M4 — Serving y gobierno

- [x] `serve-pg` sobre el fork de duckgres con login → rol (TLS opcional, ban por intentos).
      Evidencia: `TestE2EServe` + prueba manual con psql 18.
- [x] Grants, filtros por fila y máscaras → vistas `role_<rol>` (por CLI: `duct grant|policy`);
      guard con el parser de DuckDB. Evidencia: `TestE2EServe` (24 + 33 sentencias hostiles
      rechazadas). Sintaxis SQL: ver v0.2.
- [x] Auditoría en `duct.duct_audit` (permitidas y denegadas, ambos protocolos).
- [x] `serve-http` estilo ClickHouse (JSON, CSV, ArrowStream, Parquet) + `/healthz` y `/metrics`.

## M5 — Web mínima

- [x] `modules/web`: templ + Datastar + Tailwind standalone + CodeMirror (esbuild vía Go),
      embebido, sin Node. Evidencia: 16 tests de `modules/web`.
- [x] Login, catálogo (solo lo del rol) y editor SQL con resultados. Evidencia: prueba manual
      2026-10-06 contra `duct serve` real.

## Cierre de v0.1

- [x] `examples/demo/` con los cinco pasos como test e2e (`just e2e`, job `e2e` en CI).
      Evidencia: `TestDemo` PASS (15 s), con ODBC contra Postgres en Podman.
- [x] Catálogo Postgres: catálogo DuckLake + estado de Duct en Postgres, contraseña por env,
      `duct catalog migrate|info`, 12 escritores concurrentes. Evidencia: `just test-integration`.
- [x] Web: sesiones en cookie cifrada (XChaCha20-Poly1305, rotación de clave, timeouts) y
      límite de intentos por usuario e IP (429). Evidencia: `modules/web/session_test.go`.
- [x] `duct run` evalúa el SELECT una vez (staging en memoria). Evidencia:
      `TestRefreshEvaluatesOnce` (20 000 filas aleatorias, conteos exactos).

**v0.1 cumplida (2026-10-07):** `just check`, `just e2e` y `just test-integration` en verde.

Pendientes conocidos para v0.2:
- [x] Reintento de conflictos (`core/txretry`: conflictos de DuckLake, serialización de
  Postgres y SQLite ocupado) en `run` e `ingest`; lease por fuente en la ingesta (sin duplicados).
  Evidencia: `TestConcurrentRunSameTarget`, `TestConcurrentIncrementalIngest`, `TestIngestLock`
  (10/10 tras reintentar "database is locked").
- [x] Sintaxis SQL para gobierno (`CREATE ROLE`, `GRANT`, `SHOW GRANTS`, `ALTER TABLE … SET ROW
  FILTER | ALTER COLUMN … SET MASK … FOR ROLE`): `duct sql` y, por `duct serve`, solo el rol
  `duct_admin`. Evidencia: golden tests en `core/governance/testdata/sql`, `TestE2EGovernanceSQL`,
  `TestE2EServeAdmin`. Ver ADR 0007. Parche `QueryAccessPolicy.Intercept` commiteado en el fork (`3e26bf58`).
- [ ] Subir a DuckDB 2.0 (esperar tag de duckdb-go con extensiones compatibles).

## v0.2 — Almacenamiento S3

- [x] `storage = "s3://bucket/prefix"` de punta a punta con RustFS (SQLite y Postgres como
      catálogo): init → ingest → run → gc → serve (pg + http) como rol; bloqueo con
      `allowed_directories` al prefijo (niega otro prefijo del mismo bucket); credenciales solo
      por env, secretos TEMPORARY. Evidencia: `test/integration/s3_rustfs_test.go`.
- [x] STS AssumeRole con política de sesión por prefijo (`[s3] role_arn`), renovación antes de
      vencer (test con STS falso; en RustFS real falta esperar un vencimiento). Evidencia:
      `TestS3STSScopedCredentials`, `core/s3conn`.
- [x] Migración `./lake` → `s3://` con `rclone sync` + cambiar `storage`. Evidencia:
      `TestS3MigrateFromLocal`.
- [x] Job de CI con `test-integration`: ver «Pendiente»: job `integration`.

## Streaming y alertas (2026-10-07)

- [x] `duct stream`: Kafka → Bronze (franz-go), commit de offsets tras el commit de DuckLake,
      sin duplicados por reentrega, rejects, evolución de esquema, dentro de `duct serve` con
      `[stream]`. Evidencia: `TestStreamWriter` (consumidor falso), `TestStreamKafkaToBronze`
      (Kafka real en Podman: mediana 205 ms, `kill -9` sin pérdida ni duplicados, lag 0).
- [x] `duct alerts`: reglas `alerts/*.sql`, ventana en DuckDB en memoria, estado firing/resolved
      con dedup, registro en `bronze.duct_alerts`; canales ntfy, webhook, PagerDuty, WhatsApp.
      Evidencia: `core/alerts` tests, `TestAlertsRunner`, `TestAlertsKafka` (umbral ~115 ms,
      resolución ~195 ms, sensor mudo a 2,0 s), `TestServeRunsStreamAndAlerts`.
- [ ] WhatsApp contra la API real de Meta (hoy solo `httptest`: falta cuenta, número y plantilla
      *utility* aprobada).
- [x] Alertas (2026-10-07, ADR 0009): `FOR`/`RESOLVE_FOR`/`REPEAT`, silencios (`duct alerts silence`)
      y activo/activo con un lease por (regla, clave) en el estado de Duct. Evidencia:
      `TestTracker*`, `TestAlertsHysteresisAndReminders`, `TestAlertsSilences`, `TestAlertsActiveActive`
      (SQLite, dos instancias) y `test/integration` `TestAlertsActiveActive` (Postgres + Kafka, `kill -9`).
- [x] Streaming: DLQ por tipo incompatible y métricas operativas (2026-12-22, ADR 0003):
      `on_type_error: fail|dlq` (por defecto `fail`) en `streams/*.yaml` y `specs/stream.schema.json`;
      `DecodeForTable` valida valores contra `DESCRIBE` (bool, enteros con rango, float/double/decimal,
      date, timestamp, uuid, json con `jsonText` para strings JSON) y desvía solo las filas inválidas a
      `bronze.<tabla>_rejects` en la misma transacción. Métricas nuevas:
      `duct_stream_dlq_total{stream,reason}`, `duct_stream_skipped_total`,
      `duct_stream_retries_total`, `duct_stream_batch_duration_seconds`. `Writer.Run` ahora devuelve
      `nil` cuando `ctx` se cancela durante un reintento. Evidencia: `TestDecodeForTableTypes`,
      `TestSchemaMatchesConfig`, `TestStreamDLQAndMetrics`, `TestStreamTypeErrorFailStallsAndRetries`.
- [ ] Streaming: Avro/Protobuf con registry.

## v0.3 — Orquestación, contratos, semántica (2026-10-07)

- [x] Orquestador: `jobs/*.yaml` (cron con zona horaria, `on_snapshot`, `on_file`, DAG con
      reintentos/timeout), tareas pipeline/ingest/shell/python/notebook, alertas por canal;
      una corrida por tick entre varias máquinas. Evidencia: `TestE2EJobs*`,
      `TestJobsTwoServersFireOnce`.
- [x] Contratos ODCS (`duct contract lint|diff|test|compile|freshness`), aplicados en `duct run`
      y en jobs vía `contracts.RunPipeline`. Evidencia: `TestE2EContracts`, demo con contrato.
- [x] Capa semántica Ossie 0.2.0-dev (compilador propio sobre vistas por rol, sin fan-out) +
      servidor MCP (`list_metrics`, `describe`, `query_metrics`). Evidencia: `TestE2EMCP`.
- [x] Streaming y alertas (sección anterior).

## Dashboards (2026-10-07)

- [x] `dashboards/*.yaml` (filtros select/multiselect/daterange, gráficos line|bar|area|pie|table|kpi|
      scatter|heatmap, layout en grilla de 12, opciones acotadas) + `specs/dashboard.schema.json` +
      `duct dashboard lint|list` (valida contra el modelo Ossie: nombres y joins sin fan-out).
      Evidencia: `core/dashboards` tests, `TestDashboardLint`.
- [x] Web: `/dashboards`, `/dashboards/{name}`, `POST .../data` (SSE), consulta por `SemanticQuerier`
      como la identidad de la sesión, caché LRU por (snapshot DuckLake, rol, request), filtros
      cruzados por click/brush con Datastar, isla ECharts 6.1.0 (`static/charts.js`, 670 KB) con temas
      claro/oscuro. Evidencia: `modules/web/dashboards_test.go`, `TestE2EDashboards`, capturas en
      `/tmp/duct-ui-shots/dashboard-*.png` (Chromium headless, sin errores de consola/CSP).
- [x] Web: páginas Trabajos y Admin (2026-10-12, ADR 0012). Trabajos (todos los roles, acciones solo
      `duct_admin`): lista (horario legible + zona, disparadores, última ejecución, próxima, activo/pausa),
      detalle con DAG en SVG (sin xyflow, bundle intacto), historial, detalle de ejecución con estado por
      tarea, error y salida, y en vivo por SSE; acciones Ejecutar ahora, Cancelar y Pausar/Reanudar
      (orquestador: `JobDisabled`/`SetJobEnabled`, `StartRun`, `CancelRun`, sin migración). Admin (solo
      `duct_admin`, 403 al resto): estado, usuarios (crear, deshabilitar, restablecer contraseña, rol),
      roles con permisos, filtros de filas, máscaras y cuota, tokens y visor de auditoría paginado; todo vía
      la API admin (`admin.API.Invoke`), secretos mostrados una sola vez. Contrato: `AdminCaller`,
      `AuditReader`, `JobsConsole` (opcionales). Evidencia: `modules/web/console_test.go`,
      `TestE2EWebConsole`, capturas en `~/.cache/duct-ui-shots/` (Chromium, sin errores de consola/CSP).
      Falta: borrar usuarios/roles desde la web, editar jobs, logs completos por tarea, estado en vivo
      en la lista.
- [ ] Dashboards: caché compartida entre procesos (hoy en memoria), exportar a imagen/PDF,
      parámetros en la URL (filtros compartibles), alertas sobre un gráfico.
      Cerrado (2026-12-22): dashboards por rol (`grants` en `dashboards/*.yaml` y `specs/dashboard.schema.json`;
      vacío/omitido permite a todos los roles autenticados, `duct_admin` siempre tiene acceso; listado en
      `/dashboards` y `/catalog`, 403 en `GET /dashboards/{name}` y `POST .../data` antes de consultar;
      columna `grants:` en `duct dashboard list`). Evidencia: `core/dashboards` (`TestDashboardGrants`,
      `TestSchema`), `modules/web` (`TestDashboardGrants`), `cmd/duct` (`TestDashboardLint`, `TestE2EDashboards`).

## Pendiente (sin orden aún)

- [x] marimo integrado: `duct notebook` (servidor privado + token del usuario, entorno con lista blanca)
      y montaje ASGI con auth HTTP+WebSocket (protocolo `notebook`, `[serve.notebook]`). Evidencia:
      `TestNotebookScript`, `TestServeNotebookAuth` (WebSocket sin token: 403), `test_asgi.py`, `TestSDKTransports`
      (`duct.connect` por ArrowStream y psycopg). 2026-10-18: sección «Notebooks» en la consola web (ADR 0006):
      lista `notebooks/*.py`, edición (roles de `[notebooks] editors`) o ejecución embebida con un proceso marimo
      por usuario detrás de la sesión de Duct (http y WebSocket), token propio de corta vida, bloqueo por archivo,
      historial de versiones con diff y restauración, comentarios con resolver y auditoría, crear/renombrar/eliminar.
      Evidencia: `TestNotebooksConsole` (marimo simulado), `TestNotebooksIdle`, `TestNotebooksMarimo` (marimo real
      por el proxy), `core/notebooks` tests. Falta: RTC (colaboración en vivo), anclar comentarios a celdas
      (marimo no guarda ids), bloqueo entre varias instancias de `duct serve`.
- [x] Notebooks seguros (2026-10-18, ADR 0006 «Sandbox y origen aparte»): cada proceso marimo corre en bubblewrap
      (solo `notebooks/` y el venv; sin `lake/`, `.duct/` ni `duct.toml`; `[notebooks] sandbox`) y se sirve desde un origen
      aparte (`[serve.web] notebooks_listen` / `notebooks_url`) al que se entra con un ticket de un solo uso; la cookie de la
      consola no vale allí. Con ambos activos, `editors = ["duct_admin", "analistas"]` es seguro para el kernel y el HTML/JS.
      Evidencia: `core/contract/v1/sandbox/sandbox_test.go`, `modules/web/nbauth_test.go`, `TestNotebooksOrigin`, `TestNotebooksMarimo`
      (sandbox con marimo real) y comprobación en Chromium (marimo en edición dentro del iframe, `.duct/` y lake inexistentes,
      JS del notebook sin acceso a la consola). Residuales: ver ADR 0006 y la entrada siguiente.
- [x] MLflow opcional (`duct enable mlflow`, `duct mlflow`, `mlflow.*` por `ATTACH` de solo lectura,
      `duct.mlflow.score`). Evidencia: `TestMLflowIntegration` (MLflow 3.17.0 real), `TestMLflowOnPostgresCatalog`
      (`just test-integration`). 2026-10-18: `duct mlflow sync` y `[mlflow] sync = true` (a `bronze.mlflow_*`), serving online
      (`duct mlflow serve-model` + proxy `/models/<nombre>/invocations` con token, rol y auditoría; ADR 0010). Evidencia:
      `TestMLflowIntegration`, `TestModelProxyAuth`, `TestMLflowOnPostgresCatalog`. Falta: un entorno por modelo, límites de CPU/RAM propios.
- [x] UDFs Python (`functions/*.py`, `@duct.function`, escalares y vectorizadas) y ejecutables stdin/stdout
      (`functions/*.toml`); solo `duct_admin` en `duct serve`. Evidencia: `TestE2EFunctions`,
      `TestE2EServeFunctionsAdminOnly`, `core/udf` tests; costo por lote en ADR 0005. 2026-10-12:
      tipos DATE/TIMESTAMP/DECIMAL/LIST/STRUCT (`TestE2EFunctionsTypesAndTables`, `TestUDFComplexTypes`,
      `TestExecComplexTypes`), `@duct.table_function` (`TestRegisterTable`, `TestPythonTypesAndTableFunctions`) y
      recarga en caliente en `duct serve` (`TestServeFunctionsHotReload`, `TestManagerReload`,
      `TestManagerReloadDrainsInFlight`). Falta: agregados (duckdb-go no expone la API; ver ADR 0005),
      argumentos con nombre en funciones de tabla, y recargar una firma cambiada sin reiniciar (DuckDB crearía una sobrecarga).
- [x] OpenSharing fase 1 (por consulta) y fase 2 (servidor REST con copias Parquet filtradas y
      enmascaradas, URLs firmadas ~15 min, local y S3) (ADR 0014, sección Implementado).
      Evidencia: `TestE2EShare` (cliente oficial `delta-sharing`), `TestShareS3RustFS`,
      `modules/sharing-server` tests. 2026-10-18: historial por tabla (`--history`, `keep_versions`),
      time travel por `version`/`timestamp`, CDF (`/changes`, `startingVersion`; `_change_type` neteado por fila
      con el filtro y las máscaras del destinatario; huecos explícitos) y poda por estadísticas
      (`jsonPredicateHints`/`predicateHints`). Evidencia: `TestTimeTravelAndChangeFeed`, `TestPredicateHints`,
      `TestE2EShareHistory` (cliente oficial), `TestShareHistoryS3RustFS`. Iceberg REST evaluado y diferido
      (diseño en ADR 0014: falta STS en RustFS/Garage). Falta: Iceberg REST, límite de intentos.
- [x] Contrato de operabilidad (ADR 0013, 2026-10-07): `duct backup|restore` con manifiesto y
      verificación (catálogo SQLite o Postgres, lake local o S3, `--catalog-only`, `--keep`), API admin
      `/admin/v1` (+ `specs/admin.openapi.yaml`), cuotas por rol, `/readyz` y `/metrics` ampliado.
      Evidencia: `TestE2EBackupRestoreSQLite`, `TestE2EAdminAPI`, `TestQuotaConcurrent`,
      `TestBackupRestoreS3` (SQLite y Postgres sobre RustFS).
- [x] Auditoría v2 (2026-10-07, ADR 0007): retención `[audit] retention` (gc, serve cada hora,
      `duct audit prune`), exportación idempotente a `bronze.duct_audit_log` (`[audit] export`,
      `duct audit export`), aciertos de caché de dashboards (agregados por minuto), filas del CLI
      (`[audit] cli`), `occurred_at` normalizado + índices, redacción y `duct audit query`. Evidencia:
      `cmd/duct/audit_test.go`. Falta: columnas de tiempo reales en SQLite (límite de DuckDB), redacción
      con parser en vez de expresiones regulares.
- [x] Cuotas en el protocolo Postgres (verificado 2026-12-22). Evidencia: `cmd/duct/serve_quota_test.go` (`TestE2EServePGQuotas`, PASS 15,40 s; `max_rows` y `max_concurrent` con SQLSTATE `53400` y los mismos contadores que HTTP/MCP/web).
- [x] Respaldo (2026-10-12, ADR 0013): cifrado con age (`--encrypt`/`--recipient`, `--identity`), lakes
      `ENCRYPTED` (claves por archivo y flag preservados), copia y subida multipart (> 5 GiB) y
      `duct restore --table`. Evidencia: `TestE2EBackupEncrypted`, `TestE2EBackupEncryptedLake`,
      `TestE2ERestoreTables`, `TestMultipartPutAndCopy`, `TestBackupMultipartS3`. Falta: passphrase/rotación
      de destinatarios, restaurar particiones/vistas/historial de una tabla, `duct init` con lake cifrado.
- [x] Job de CI `integration` (docker run de Postgres, RustFS y Kafka + `just test-integration` con
      `DUCT_TEST_*`). Evidencia: las 17 pruebas pasan en local contra servidores externos (192 s);
      falta verlo verde en Actions.
- [x] Semántica (2026-10-07, ADR 0011): métricas derivadas entre hechos, filtros sobre métricas (HAVING),
      preagregados por rol en `semantic_cache` (solo si frescos; una política nueva los invalida al
      instante) y recarga en caliente del modelo. Evidencia: `core/semantic` (goldens),
      `TestSemanticDerivedHavingAndPreaggregates`, `TestServeSemanticHotReload`.
- [x] Jobs (2026-10-07, ADR 0005): recarga en caliente de `jobs/`, `[jobs] history_retention`, `catchup`.
      Evidencia: `TestJobsHotReload`, `TestJobsCatchup`, `TestJobsHistoryRetention`.
- [ ] Semántica: preagregados incrementales (hoy reconstrucción completa por rol), `refresh` por horario.
      Cerrado (2026-12-22): dashboards YAML con filtros de métrica (`where: [{metric, op, value}]`, HAVING,
      mutuamente excluyente con `field` y sin `like`/`not_like` en `core/dashboards` y `specs/dashboard.schema.json`;
      reenviado a `SemanticFilter.Metric` y validado en `duct dashboard lint`). Evidencia: `core/dashboards`
      (`TestParseErrors`, `TestRequest`, `TestSchema`), `cmd/duct` (`TestDashboardLint`, `TestE2EDashboards`).
- [x] Alertas (2026-12-22, ADR 0009): relojes de `FOR`/`RESOLVE_FOR` persistidos (migración 15
      `alerts_v3`: `duct.duct_alert_pending` y `duct.duct_alert_state.clearing_since_us`) y silencios
      por severidad y etiquetas (`duct alerts silence [<regla>] [--severity S] [--label k=v ...]`).
      Evidencia: `TestTrackerClockChangesAndSeeds`, `TestSilenceMatchesAlert`,
      `TestTiming/TestAlertsPersistClocks`, `TestTiming/TestAlertsSilencesByLabelAndSeverity`.
- [x] Fix de fuga de contenedor RustFS en `test/integration/*s3*` (2026-12-22): `podman()` en `odbc_postgres_test.go`
      ahora separa stdout/stderr (antes `CombinedOutput()` podía contaminar el ID del contenedor con avisos o progreso de pull y
      romper `podman rm -f` en silencio); `startRustFS` usa `--name` determinista + `--label duct.test=rustfs`, registra
      `t.Cleanup` con `context.Background()` + timeout (`podman rm -f --ignore -t 5`) antes de `podman run`, y `s.do` fija
      timeout de 30 s para no bloquear el sondeo hasta `SIGQUIT`. Evidencia: `go vet -tags "integration duckdb_arrow" ./test/integration/...`
      y compilación `go test -tags "integration duckdb_arrow" -c -o /dev/null ./test/integration/...` (pendiente re-ejecutar contra RustFS real en CI).
- [ ] Iceberg REST para OpenSharing: diferido por tamaño (~2.000 líneas), no por viabilidad: RustFS sí da STS (ADR 0007).
- [x] Menor privilegio de los autores y sandbox de tareas (2026-10-18, ADR 0006 y 0005): el código de un notebook corre con el menor privilegio entre el lector y sus autores sin
      revisar (banner + «Confiar en esta versión» por usuario y hash, auditado; edición, ejecución y tareas `notebook` de jobs, que fallan cerradas hasta
      `duct notebook approve`); tareas `python`/`notebook` de jobs, workers de UDF Python y el protocolo `notebook` en bubblewrap (`[sandbox] mode|jobs|udf|shell|notebooks`,
      `shell` opt-in, `sandbox:`/`writable:` por tarea). Evidencia: `TestNotebooksAuthorTrust`, `TestNotebookJobGuard`, `TestJobSandbox`,
      `core/contract/v1/sandbox`, `TestPythonSandboxed*`. La CLI `duct notebook` queda sin sandbox a propósito (ADR 0006).
- [ ] Notebooks, residuales (2026-12-22): UDF/notebooks conservan la red (proxy de consultas por socket Unix).
      Cerrado (2026-12-22): UDFs ejecutables (`functions/*.toml`) corren ahora en bubblewrap con la misma política
      `[sandbox] udf` que los workers Python (`opt.sandboxed(e.Command, false)`: proyecto de solo lectura sin `.duct/`,
      lake local, `duct.toml`, `.git` ni `.env*`, sin binds de venv Python, reenvío de `Options.ExtraEnv` y sin `DUCT_*`/`AWS_*`;
      rutas relativas dentro del proyecto se resuelven respecto a `opt.Root`). Evidencia: `core/udf`
      (`TestExecSandboxedIsolation`, `TestExecSandboxedTSVJSONTimeoutAndEscape`), `cmd/duct` (`TestE2EExecFunctionSandbox`).
      Cerrado: la regla de autores ahora compara permisos efectivos
      (`duct_grants`, `duct_row_filters`, `duct_masks`, con `duct_admin` como tope; contención conservadora por igualdad normalizada).
      Evidencia: `TestRolePermsContains`, `TestEvaluateAuthorsPermissionLattice`, `TestNotebooksAuthorTrust`,
      `TestNotebooksSandboxWriteIsAttributed`, `TestNotebookJobGuard`.
      Cerrado (2026-12-22): un origen por notebook sin DNS/TLS externo en modo loopback por defecto (un listener en puerto efímero
      por notebook, `Host` sellado en ticket/cookie, rutas y tickets fijados a su notebook) y plantilla opcional
      `notebooks_url = "https://{name}.nb.example.com"` con etiqueta DNS determinista sin colisiones (`nbHostLabel`).
      Evidencia: `TestNBHostLabelAndParseNBURL`, `TestNotebookPerOriginLoopback`, `TestNotebookPerOriginTemplate`,
      `TestNotebooksOrigin`, `TestNotebooksConsole`. Limitación: en loopback los navegadores no aíslan cookies por puerto
      (en producción usar la plantilla wildcard en `notebooks_url`); con `notebooks_listen` explícito sin `{name}` se conserva el
      origen compartido por compatibilidad.
- [ ] Subir a DuckDB 2.0 (despriorizado por el usuario).
