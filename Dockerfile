# Builds both runnable applications from source. First build downloads Maven dependencies.
FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml ./
COPY ledger-app/pom.xml ledger-app/
COPY channel-sim/pom.xml channel-sim/
COPY drills/pom.xml drills/
COPY ledger-app/src ledger-app/src
COPY channel-sim/src channel-sim/src
RUN mvn -B -q -pl ledger-app,channel-sim -am package -DskipTests

FROM eclipse-temurin:21.0.5_11-jre AS ledger-app
ENV TZ=UTC
COPY --from=build /src/ledger-app/target/ledger-app-0.1.0-exec.jar /app/app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-Duser.timezone=UTC", "-jar", "/app/app.jar"]

FROM eclipse-temurin:21.0.5_11-jre AS channel-sim
ENV TZ=UTC
COPY --from=build /src/channel-sim/target/channel-sim-0.1.0-exec.jar /app/app.jar
EXPOSE 8090
ENTRYPOINT ["java", "-Duser.timezone=UTC", "-jar", "/app/app.jar"]
