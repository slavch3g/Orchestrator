#!/usr/bin/env bash
set -eu

# Routing is an additional check; it never grants scope or merge authority.
case "$PR_BASE" in
  develop|main|batch/*|llm-15-integrations) ;;
  *) echo 'Unexpected PR target'; exit 1 ;;
esac
if [ "$PR_HEAD" = llm-54-linear-intake ] && [ "$PR_BASE" != llm-15-integrations ]; then
  echo 'LLM-54 must target its parent'; exit 1
fi
if [ "$PR_BASE" = llm-15-integrations ] && [ "$PR_HEAD" != llm-54-linear-intake ]; then
  echo 'Child route requires explicit authorization'; exit 1
fi
if [ "$PR_BASE" = main ] && [ "$PR_HEAD" != develop ]; then
  echo 'Main releases must originate from develop'; exit 1
fi
