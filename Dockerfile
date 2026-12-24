FROM golang:1.24 AS build
WORKDIR /src
COPY go.* ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -o /experiment .
FROM scratch
COPY --from=build /experiment /experiment
USER 65532
ENTRYPOINT ["/experiment"]
CMD ["-policy","method","-scenario","method"]
