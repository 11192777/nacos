ARG MAVEN_IMAGE=maven:3.9.11-eclipse-temurin-21
ARG RUNTIME_IMAGE=eclipse-temurin:8-jre-jammy
ARG NACOS_VERSION=2.3.2

FROM ${MAVEN_IMAGE} AS builder

ARG MAVEN_REPO_MIRROR=https://maven.aliyun.com/repository/public
ARG MVN_ARGS="-Prelease-nacos -Dmaven.test.skip=true clean install -U"

WORKDIR /workspace
COPY . .
RUN if [ -n "${MAVEN_REPO_MIRROR}" ]; then \
        mkdir -p /root/.m2 \
        && printf '%s\n' \
            '<settings xmlns="http://maven.apache.org/SETTINGS/1.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://maven.apache.org/SETTINGS/1.0.0 https://maven.apache.org/xsd/settings-1.0.0.xsd">' \
            '  <mirrors>' \
            '    <mirror>' \
            '      <id>build-mirror</id>' \
            '      <mirrorOf>*</mirrorOf>' \
            "      <url>${MAVEN_REPO_MIRROR}</url>" \
            '    </mirror>' \
            '  </mirrors>' \
            '</settings>' \
            > /root/.m2/settings.xml; \
    fi
RUN mvn ${MVN_ARGS}

FROM ${RUNTIME_IMAGE}

ARG NACOS_VERSION

ENV NACOS_HOME=/home/nacos \
    MODE=standalone \
    FUNCTION_MODE=all \
    MEMBER_LIST="" \
    EMBEDDED_STORAGE="" \
    NACOS_SERVER_PORT=8848 \
    JVM_XMS=512m \
    JVM_XMX=512m \
    JVM_XMN=256m \
    JAVA_OPT_EXT=""

RUN groupadd --system nacos \
    && useradd --system --gid nacos --home-dir "${NACOS_HOME}" --shell /usr/sbin/nologin nacos

WORKDIR /home
COPY --from=builder /workspace/distribution/target/nacos-server-${NACOS_VERSION}.tar.gz /tmp/nacos.tar.gz

RUN tar -xzf /tmp/nacos.tar.gz -C /home \
    && rm /tmp/nacos.tar.gz \
    && mkdir -p "${NACOS_HOME}/logs" "${NACOS_HOME}/data" \
    && chown -R nacos:nacos "${NACOS_HOME}"

USER nacos
WORKDIR ${NACOS_HOME}

EXPOSE 8848 9848 9849
VOLUME ["/home/nacos/logs", "/home/nacos/data"]

ENTRYPOINT ["/bin/sh", "-ec", "JAVA_OPTS=\"-Xms${JVM_XMS} -Xmx${JVM_XMX} -Xmn${JVM_XMN}\"; if [ \"${MODE}\" = \"standalone\" ]; then JAVA_OPTS=\"${JAVA_OPTS} -Dnacos.standalone=true\"; else if [ \"${EMBEDDED_STORAGE}\" = \"embedded\" ]; then JAVA_OPTS=\"${JAVA_OPTS} -DembeddedStorage=true\"; fi; fi; if [ \"${FUNCTION_MODE}\" = \"config\" ] || [ \"${FUNCTION_MODE}\" = \"naming\" ]; then JAVA_OPTS=\"${JAVA_OPTS} -Dnacos.functionMode=${FUNCTION_MODE}\"; fi; exec java ${JAVA_OPTS} ${JAVA_OPT_EXT} -Dnacos.member.list=${MEMBER_LIST} -Dloader.path=${NACOS_HOME}/plugins,${NACOS_HOME}/plugins/health,${NACOS_HOME}/plugins/cmdb,${NACOS_HOME}/plugins/selector -Dnacos.home=${NACOS_HOME} -jar ${NACOS_HOME}/target/nacos-server.jar --spring.config.additional-location=file:${NACOS_HOME}/conf/ --logging.config=${NACOS_HOME}/conf/nacos-logback.xml --server.max-http-header-size=524288 --server.port=${NACOS_SERVER_PORT}"]
