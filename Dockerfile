FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY . .
ARG MODULE
RUN mvn -q -B -DskipTests -pl ${MODULE} -am package

FROM eclipse-temurin:21-jre
ARG MODULE
COPY --from=build /src/${MODULE}/target/${MODULE}-1.0.0-exec.jar /app.jar
ENTRYPOINT ["java", "-jar", "/app.jar"]
