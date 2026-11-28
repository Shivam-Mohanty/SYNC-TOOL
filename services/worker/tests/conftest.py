# Unit tests mock psycopg, so they use Windows' default ProactorEventLoop.
# Live Postgres scripts/entrypoints set WindowsSelectorEventLoopPolicy() in main().

