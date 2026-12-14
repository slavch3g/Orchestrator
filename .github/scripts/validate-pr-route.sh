#!/usr/bin/env bash
set -eu

# Routing is an additional deterministic check, not merge/scope authorization.
case "$PR_BASE" in
  llm-66-batch-lifecycle)
    case "$PR_HEAD" in
      llm-88-dispatch-guard|llm-89-verified-execution-logs) ;;
      *) echo 'LLM-66 child route requires explicit authorization'; exit 1 ;;
    esac ;;
  llm-30-supervisor)
    case "$PR_HEAD" in
      llm-63-sup-manifest-planning|llm-66-batch-lifecycle|llm-68-monitoring|llm-95-batch-pr-intent) ;;
      *) echo 'LLM-30 child route requires explicit authorization'; exit 1 ;;
    esac ;;
  develop|main|batch/*|llm-11-scheduler|llm-13-orchestration|llm-15-integrations) ;;
  llm-17-model-routing)
    case "$PR_HEAD" in
      llm-52-model-capabilities|llm-53-quota-routing) ;;
      *) echo 'LLM-17 child route requires explicit authorization'; exit 1 ;;
    esac ;;
  *) echo 'Unexpected PR target'; exit 1 ;;
esac
if [ "$PR_HEAD" = llm-88-dispatch-guard ] && [ "$PR_BASE" != llm-66-batch-lifecycle ]; then
  echo 'LLM-88 child must target llm-66-batch-lifecycle'; exit 1
fi
if [ "$PR_HEAD" = llm-89-verified-execution-logs ] && [ "$PR_BASE" != llm-66-batch-lifecycle ]; then
  echo 'LLM-89 child must target llm-66-batch-lifecycle'; exit 1
fi
if [ "$PR_HEAD" = llm-63-sup-manifest-planning ] && [ "$PR_BASE" != llm-30-supervisor ]; then
  echo 'LLM-63 child must target llm-30-supervisor'; exit 1
fi
if [ "$PR_HEAD" = llm-66-batch-lifecycle ] && [ "$PR_BASE" != llm-30-supervisor ]; then
  echo 'LLM-66 child must target llm-30-supervisor'; exit 1
fi
if [ "$PR_HEAD" = llm-68-monitoring ] && [ "$PR_BASE" != llm-30-supervisor ]; then
  echo 'LLM-68 child must target llm-30-supervisor'; exit 1
fi
if [ "$PR_HEAD" = llm-95-batch-pr-intent ] && [ "$PR_BASE" != llm-30-supervisor ]; then
  echo 'LLM-95 child must target llm-30-supervisor'; exit 1
fi
if [ "$PR_HEAD" = llm-30-supervisor ] && [ "$PR_BASE" != develop ]; then
  echo 'Supervised LLM-30 parent must target develop'; exit 1
fi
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
  llm-54-linear-intake|llm-55-linear-sync|llm-57-github-operations|llm-59-hosted-control-plane)
    if [ "$PR_BASE" != llm-15-integrations ]; then
      echo 'Child must target its parent'; exit 1
    fi ;;
  llm-15-integrations)
    if [ "$PR_BASE" != develop ]; then
      echo 'LLM-15 parent must target develop'; exit 1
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
if [ "$PR_HEAD" = llm-52-model-capabilities ] && [ "$PR_BASE" != llm-17-model-routing ]; then
  echo 'LLM-52 child must target llm-17-model-routing'; exit 1
fi
if [ "$PR_HEAD" = llm-53-quota-routing ] && [ "$PR_BASE" != llm-17-model-routing ]; then
  echo 'LLM-53 child must target llm-17-model-routing'; exit 1
fi
case "$PR_HEAD" in
  llm-56-policy-packets|llm-58-worktrees|llm-61-correction-lifecycle|llm-64-integration-cleanup|llm-13-integration-correction-a|llm-13-integration-correction-b|llm-13-ancestry-reconciliation)
    if [ "$PR_BASE" != llm-13-orchestration ]; then
      echo 'LLM-13 child must target its authorized parent'; exit 1
    fi ;;
esac
if [ "$PR_BASE" = llm-13-orchestration ]; then
  case "$PR_HEAD" in
    llm-56-policy-packets|llm-58-worktrees|llm-61-correction-lifecycle|llm-64-integration-cleanup|llm-13-integration-correction-a|llm-13-integration-correction-b|llm-13-ancestry-reconciliation) ;;
    *) echo 'LLM-13 child route requires explicit authorization'; exit 1 ;;
  esac
fi
if [ "$PR_HEAD" = llm-13-orchestration ] && [ "$PR_BASE" != develop ]; then
  echo 'Supervised LLM-13 parent must target develop'; exit 1
fi
if [ "$PR_HEAD" = llm-17-model-routing ] && [ "$PR_BASE" != develop ]; then
  echo 'Supervised LLM-17 parent must target develop'; exit 1
fi
