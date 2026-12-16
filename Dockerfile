# Build once on the build machine's own architecture: Java bytecode is portable,
# so multi-arch images don't need an emulated Maven build.
FROM --platform=$BUILDPLATFORM maven:3.10.0-eclipse-temurin-27 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q package -DskipTests

FROM eclipse-temurin:21-jre
RUN useradd --system --uid 10001 --no-create-home metadata \
 && mkdir /data && chown metadata /data
COPY --from=build /src/target/metadata-service.jar /app/metadata-service.jar
USER metadata
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/metadata-service.jar", "--host", "0.0.0.0", "--port", "8080", "--data-dir", "/data"]
