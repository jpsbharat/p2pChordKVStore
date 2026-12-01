FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml ./
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B package -DskipTests

FROM eclipse-temurin:17-jre-alpine
RUN addgroup -S chord && adduser -S -G chord chord
WORKDIR /app
COPY --from=build --chown=chord:chord /build/target/p2pChordKVStore-1.0-SNAPSHOT.jar app.jar
USER chord
EXPOSE 9001
ENV CHORD_POD_MODE=true CHORD_PORT=9001
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
