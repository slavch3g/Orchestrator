#!/usr/bin/env bash
set -eu

# Routing is an additional check; it never grants scope or merge authority.
case "$PR_BASE" in
  develop|main|batch/*|llm-15-integrations) ;;
  *) echo 'Unexpected PR target'; exit 1 ;;
esac
case "$PR_HEAD" in
  llm-54-linear-intake|llm-55-linear-sync|llm-57-github-operations|llm-59-hosted-control-plane)
    if [ "$PR_BASE" != llm-15-integrations ]; then
      echo 'Child must target its parent'; exit 1
    fi ;;
esac
if [ "$PR_BASE" = llm-15-integrations ]; then
  case "$PR_HEAD" in
    llm-54-linear-intake|llm-55-linear-sync|llm-57-github-operations|llm-59-hosted-control-plane) ;;
    *) echo 'Child route requires explicit authorization'; exit 1 ;;
  esac
fi
if [ "$PR_BASE" = main ] && [ "$PR_HEAD" != develop ]; then
  echo 'Main releases must originate from develop'; exit 1
fi
