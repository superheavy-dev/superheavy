FROM python:3.13.18-slim-trixie AS verify
RUN apt-get update \
    && apt-get install -y --no-install-recommends gnupg binutils \
    && rm -rf /var/lib/apt/lists/*
ARG DRIVER_PACKAGE
ARG SIGNING_KEY
ARG SIGNING_KEY_FINGERPRINT
COPY ${DRIVER_PACKAGE} /verify/driver.deb
COPY ${SIGNING_KEY} /verify/signing-key.asc
WORKDIR /verify
RUN export GNUPGHOME=/verify/gnupg \
    && mkdir -m 700 gnupg \
    && gpg --batch --quiet --import signing-key.asc \
    && ar x driver.deb debian-binary control.tar.gz data.tar.gz _gpgorigin \
    && cat debian-binary control.tar.gz data.tar.gz | gpg --batch --status-fd 1 --verify _gpgorigin - > status \
    && grep -E "^\[GNUPG:\] VALIDSIG .* ${SIGNING_KEY_FINGERPRINT}\$" status \
    && mkdir /driver \
    && tar -xzf data.tar.gz -C /driver ./usr/lib64/snowflake/odbc

FROM python:3.13.18-slim-trixie
RUN apt-get update \
    && apt-get install -y --no-install-recommends unixodbc \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyodbc==5.5.0
COPY --from=verify /driver/usr/lib64/snowflake/odbc /usr/lib64/snowflake/odbc
RUN printf '[Snowflake ODBC]\nDriver=/usr/lib64/snowflake/odbc/lib/libsfodbc.so\n' > /etc/odbcinst.ini
