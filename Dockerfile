FROM oven/bun:latest AS build

WORKDIR /app

COPY . /app

RUN bun install


FROM oven/bun:latest

COPY --from=build /app /app

WORKDIR /app

EXPOSE 8080

CMD ["bun", "index.ts"]

