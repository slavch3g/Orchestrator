#!/usr/bin/env bash
set -eu

# Routing is an additional deterministic check, not merge/scope authorization.
case "$PR_BASE" in
  develop|main|batch/*|llm-11-scheduler|llm-13-orchestration) ;;
  *) echo 'Unexpected PR target'; exit 1 ;;
esac
case "$PR_HEAD" in
  llm-43-job-queue|llm-44-leases|llm-45-authorization|llm-46-quota-policy|llm-47-credit-ledger|llm-48-provider-capability|llm-49-scheduler-integration)
    if [ "$PR_BASE" != llm-11-scheduler ]; then
      echo 'Child must target its parent'; exit 1
    fi ;;
esac
if [ "$PR_BASE" = llm-11-scheduler ]; then
  case "$PR_HEAD" in
    llm-43-job-queue|llm-44-leases|llm-45-authorization|llm-46-quota-policy|llm-47-credit-ledger|llm-48-provider-capability|llm-49-scheduler-integration) ;;
    *) echo 'Child route requires explicit authorization'; exit 1 ;;
  esac
fi
case "$PR_HEAD" in
  llm-56-policy-packets|llm-58-worktrees|llm-61-correction-lifecycle|llm-64-integration-cleanup|llm-13-integration-correction-a)
    if [ "$PR_BASE" != llm-13-orchestration ]; then
      echo 'LLM-13 child must target its authorized parent'; exit 1
    fi ;;
esac
if [ "$PR_BASE" = llm-13-orchestration ]; then
  case "$PR_HEAD" in
    llm-56-policy-packets|llm-58-worktrees|llm-61-correction-lifecycle|llm-64-integration-cleanup|llm-13-integration-correction-a) ;;
    *) echo 'LLM-13 child route requires explicit authorization'; exit 1 ;;
  esac
fi
if [ "$PR_HEAD" = llm-13-orchestration ] && [ "$PR_BASE" != develop ]; then
  echo 'Supervised LLM-13 parent must target develop'; exit 1
fi
if [ "$PR_BASE" = main ] && [ "$PR_HEAD" != develop ]; then
  echo 'Main releases must originate from develop'; exit 1
fi
