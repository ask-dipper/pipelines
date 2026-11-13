# shellcheck shell=sh
# summary: Show service logs
# targets: local ci development

compose logs "$@"
