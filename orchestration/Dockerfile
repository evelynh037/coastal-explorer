FROM astrocrpublic.azurecr.io/runtime:3.4-1

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*
USER astro
