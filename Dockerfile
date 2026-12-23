FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src src
# Tests run in CI, not on every image build.
RUN mvn -B -q package -DskipTests

FROM eclipse-temurin:21-jre
RUN useradd --system --create-home quorumkv && mkdir /data && chown quorumkv /data
USER quorumkv
COPY --from=build /src/target/quorumkv.jar /app/quorumkv.jar
VOLUME /data
ENTRYPOINT ["java", "-jar", "/app/quorumkv.jar"]
