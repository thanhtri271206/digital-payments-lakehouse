# The acceptance runner verifies this local base image ID before use.
FROM digital-payments-spark:p1.1
ENV UV_PROJECT_ENVIRONMENT=/opt/dbt-env \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    DO_NOT_TRACK=1
COPY tools/dbt/pyproject.toml tools/dbt/uv.lock /opt/dbt/
RUN uv sync --project /opt/dbt --locked --no-dev --no-cache
ENV PATH=/opt/dbt-env/bin:$PATH
WORKDIR /work
ENTRYPOINT ["python", "/probe/dbt_fixture.py"]
