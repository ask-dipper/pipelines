# shellcheck shell=sh
# summary: Stop and remove services
# targets: local ci development

compose down "$@"
