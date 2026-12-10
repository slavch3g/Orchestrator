#!/usr/bin/env bash
set -eu

# Routing is an additional deterministic check, not merge/scope authorization.
case "$PR_BASE" in
  develop|main|batch/*|llm-11-scheduler) ;;
  *) echo 'Unexpected PR target'; exit 1 ;;
esac
if [ "$PR_HEAD" = llm-43-job-queue ] && [ "$PR_BASE" != llm-11-scheduler ]; then
  echo 'LLM-43 must target its parent'; exit 1
fi
if [ "$PR_BASE" = llm-11-scheduler ] && [ "$PR_HEAD" != llm-43-job-queue ]; then
  echo 'Child route requires explicit authorization'; exit 1
fi
if [ "$PR_BASE" = main ] && [ "$PR_HEAD" != develop ]; then
  echo 'Main releases must originate from develop'; exit 1
fi
