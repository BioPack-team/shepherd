# aragorn.overlay_score: aragorn.omnicorp and aragorn.score in one task (see
# worker.py). It imports both operations from their own workers, so the image
# carries both workers' code and dependencies: omnicorp's requirements and the
# Rust scorer (workers/aragorn_score/rust; ARAGORN_SCORER chooses it), built
# into a wheel in maturin's manylinux image as in aragorn_score's image.
FROM ghcr.io/pyo3/maturin:v1.7.4 AS rust_scorer
WORKDIR /build
RUN rustup toolchain install 1.97.0 --profile minimal
COPY ./workers/aragorn_score/rust .
RUN maturin build --release --compatibility manylinux2014 --out /wheels

# Built on the shared base (shepherd_base/Dockerfile): the Python image,
# runtime settings and Shepherd's dependencies.
FROM shepherd_base

LABEL org.opencontainers.image.source=https://github.com/BioPack-team/shepherd

# Both operations' requirements (keep in step with their workers').
COPY ./workers/aragorn_overlay_score/requirements.txt .
RUN pip install -r requirements.txt

COPY --from=rust_scorer /wheels /tmp/wheels
RUN pip install /tmp/wheels/*.whl && rm -rf /tmp/wheels

# Shepherd's code; its dependencies are in the base already
COPY ./pyproject.toml .
COPY ./shepherd_utils ./shepherd_utils
RUN pip install --no-deps .

# The two operations, importable as workers.aragorn_omnicorp.worker and
# workers.aragorn_score.worker from /app (the script's directory).
COPY ./workers/__init__.py ./workers/__init__.py
COPY ./workers/aragorn_omnicorp/__init__.py ./workers/aragorn_omnicorp/worker.py ./workers/aragorn_omnicorp/
COPY ./workers/aragorn_score/__init__.py ./workers/aragorn_score/worker.py ./workers/aragorn_score/
COPY ./workers/aragorn_overlay_score .

ARG SHEPHERD_VERSION=dev
ENV SHEPHERD_VERSION=${SHEPHERD_VERSION}

# the non-root user, defined in the RENCI base image
USER nru

CMD ["python", "worker.py"]
