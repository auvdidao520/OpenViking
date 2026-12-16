// Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
// SPDX-License-Identifier: AGPL-3.0

import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { DWClient, TOPIC_ROBOT } from 'dingtalk-stream';
import { safeError, opaqueRef } from '../logger.mjs';
import { chatId, dwsMayContainMention, normalizeDwsMessage, messageId, normalizeMessage, parseChatId, parseMessageTarget } from './events.mjs';
import { requestDingTalk, sendGroup } from './api.mjs';
import { checkDws, downloadDwsMedia, dwsNotSubmitted, dwsSelfMention, DwsSubscription, queryDws, sendDws, sendDwsDirect, sendDwsFolded } from './dws.mjs';
import { directChatId, directMessageId, parseDirectMessageTarget, normalizeDirectMessage } from './direct.mjs';
import { DWS_MEDIA_TIMEOUT_MS } from './limits.mjs';
import { pruneDwsMedia } from './media.mjs';
import { loadPolicy } from './policy.mjs';
import { DingTalkState } from './state.mjs';
import { dwsChatPage, dwsHistoryPage, dwsMemberPage, dwsNativeMemberPage, dwsQueryGroup } from './queries.mjs';

// The SDK reconnects a dropped Stream by itself, every second and silently.
// One that stays down this long (a reset secret, a disabled app, no network)
// is reported. The Core restarts the Connector when all receivers are down.
const DOWN_LIMIT_MS = 60_000;
const WATCH_MS = 5_000;
const DWS_RETRY_MS = 60_000;
const DWS_NOTICE_AFTER_FAILURES = 3;
const DWS_QUERY_PAGE_LIMIT = 50;
const DWS_MENTION_LOOKUP_MS = 3_500;
// How long a personal send is remembered, so its echo is not taken for speech.
const DWS_SENT_RETENTION_MS = 6 * 60 * 60 * 1000;

// The SDK reports through console, and stdout carries the Connector protocol.
function quietConsole(logger) {
  console.log = console.info = () => logger.debug('dingtalk_sdk_status');
  console.warn = console.error = (...args) => logger.warn('dingtalk_sdk_warning', {
    error: safeError(args.find((arg) => arg instanceof Error) ?? args.join(' ')),
  });
}

// What a DWS message carried instead of text, for the skipped-content log.
function contentKind(content) {
  if (content == null) return 'missing';
  return Array.isArray(content) ? 'list' : typeof content;
}

export class DingTalkClient {
  #credentials;
  #token;
  #tokenRequest;

  constructor(config, registry, logger) {
    this.config = config;
    this.logger = logger;
    this.registry = registry;
    this.policy = null;
    this.timeoutMs = Math.min(config.sendTimeoutMs ?? 30_000, 12_000);
    this.stream = null;
    this.state = null;
    this.watch = null;
    this.dwsSends = new Map();
    this.dwsInbound = new Map();
    this.dwsContentSeen = new Set();
    this.allGroupsWarned = false;
    this.dwsFailures = 0;
    this.dwsDegraded = false;
  }

  // Spec, check and start use one policy snapshot for this worker's lifetime.
  async #getPolicy() {
    if (this.policy) return this.policy;
    const policy = await loadPolicy(this.config.dataDir, this.config.dwsCliBin ?? undefined,
      this.config.dwsAuthMode === 'shared' ? undefined : this.config.dwsConfigDir);
    if (policy.dws && this.config.dwsConfigDir) {
      policy.dws.auditDir = path.join(this.config.dwsConfigDir, 'audit');
    }
    return this.policy = policy;
  }

  async describeManifest(manifest) {
    const policy = await this.#getPolicy();
    if (!policy.dws) {
      return { ...manifest, capabilities: manifest.capabilities.filter(capability => capability !== 'search'), queries: [] };
    }
    const dwsManifest = { ...manifest, version: 'stream-dws-v1',
      operation_timeouts_ms: { 'message.media': DWS_MEDIA_TIMEOUT_MS } };
    if (policy.dws.sendAs !== 'user') return dwsManifest;
    return { ...dwsManifest, actions: {
      ...manifest.actions,
      'message.send': { ...manifest.actions['message.send'], content: ['markdown', 'file'], mentions: true },
      'message.reply': { ...manifest.actions['message.reply'], content: ['markdown', 'file'] },
    } };
  }

  async preflight() {
    await this.#getPolicy();
    const mixed = this.policy.stream && this.policy.dws;
    if (this.policy.stream || this.policy.dws?.sendAs === 'robot') {
      let credentials;
      try {
        credentials = JSON.parse(await readFile(path.join(this.config.dataDir, 'dingtalk.json'), 'utf8'));
      } catch {
        throw new Error('Configure DingTalk app credentials in the instance data directory (dingtalk.json)');
      }
      const { clientId, clientSecret, robotCode = clientId } = credentials ?? {};
      if (![clientId, clientSecret, robotCode].every((value) => typeof value === 'string' && value.trim() !== '')) {
        throw new Error('DingTalk credentials require clientId, clientSecret and a valid robotCode');
      }
      this.#credentials = { clientId, clientSecret, robotCode };
      if (!mixed) await this.#accessToken();
    }
    // In mixed mode, configuration remains required and remote authentication
    // runs in each transport so one remote outage cannot block the other.
    if (this.policy.dws && !mixed) await checkDws(this.registry, this.policy.dws);
    return { self: { id: this.#credentials?.robotCode ?? this.policy.dws.selfOpenId } };
  }

  async #accessToken() {
    if (this.#token?.expiresAt > Date.now()) return this.#token.value;
    const { clientId, clientSecret } = this.#credentials;
    this.#tokenRequest ??= requestDingTalk('/oauth2/accessToken', { appKey: clientId, appSecret: clientSecret }, this.timeoutMs)
      .then(({ accessToken, expireIn }) => {
        if (typeof accessToken !== 'string' || !accessToken || !Number.isFinite(expireIn) || expireIn <= 0) {
          throw new Error('DingTalk did not return a valid app access token');
        }
        this.#token = { value: accessToken, expiresAt: Date.now() + Math.max(0, expireIn - 60) * 1_000 };
        return accessToken;
      }).finally(() => { this.#tokenRequest = null; });
    return this.#tokenRequest;
  }

  #queryDws(args, timeoutMs = this.timeoutMs) {
    const config = this.policy.dws;
    if (!config) throw new Error('DingTalk read queries require a configured DWS profile');
    return queryDws(this.registry, config, args, timeoutMs);
  }

  // Read only enough pages to satisfy the filtered tool result, within one
  // query budget. Missing/stalled cursors leave the last page partial.
  async *#queryDwsPages(args, nextArgs = [], deadline = Date.now() + this.timeoutMs) {
    const seen = new Set();
    let cursor;
    for (let n = 0; n < DWS_QUERY_PAGE_LIMIT; n++) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        if (n === 0) throw new Error('DingTalk DWS query timed out');
        return;
      }
      const page = await this.#queryDws([...args, ...(cursor === undefined ? [] : [...nextArgs, '--cursor', cursor])], remaining);
      yield page;
      if (page.hasMore !== true) return;
      const next = page.nextCursor;
      if (!['number', 'string'].includes(typeof next) || !String(next).trim() || String(next) === '0' || seen.has(String(next))) return;
      cursor = String(next);
      seen.add(cursor);
    }
  }

  async listChats({ query = '', limit = 100 }) {
    const chats = new Map();
    let hasMore = false;
    let partial = false;
    // The CLI's max-items cannot see our group policy or name filter.
    for await (const page of this.#queryDwsPages(['+my-groups', '--limit', '200'])) {
      const result = dwsChatPage(page, this.policy, query, Infinity);
      for (const chat of result.chats) chats.set(chat.chat_id, chat);
      partial ||= page.partial === true || (Array.isArray(page.failures) && page.failures.length > 0);
      hasMore = result.has_more;
      if (chats.size >= limit) break;
    }
    return { chats: [...chats.values()].slice(0, limit), has_more: chats.size > limit || hasMore || partial };
  }

  // The configured DWS user is the only history identity, regardless of as.
  async listChatMessages({ chat_id: id, limit = 20 }) {
    const group = dwsQueryGroup(this.policy, id);
    const page = await this.#queryDws(['+messages-list', '--group', group,
      '--time', new Date().toISOString().replace(/\.\d{3}Z$/, 'Z'),
      '--forward=false', '--limit', String(limit), '--no-reactions']);
    return dwsHistoryPage(page, group, this.policy.dws.tenantId);
  }

  async searchMessages({ chat_id: id, query, limit = 20, start, end }) {
    const group = dwsQueryGroup(this.policy, id);
    const args = ['+search-msg', '--chat-id', group, '--query', query, '--limit', String(limit),
      '--no-reactions', '--no-enrich'];
    if (start) args.push('--start', start);
    if (end) args.push('--end', end);
    const page = await this.#queryDws(args);
    return dwsHistoryPage(page, group, this.policy.dws.tenantId);
  }

  async #nativeUsers(group, deadline, cap, paginate) {
    const members = new Map();
    const seen = new Set();
    let cursor;
    for (let n = 0; n < DWS_QUERY_PAGE_LIMIT; n++) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) break;
      const page = await this.#queryDws(['group', 'members', '--id', group,
        ...(cursor === undefined ? [] : ['--cursor', cursor])], remaining);
      const result = dwsNativeMemberPage(page, group, this.policy.dws.userOpenId, Infinity);
      if (result === null) return members.size ? { members: [...members.values()], has_more: true } : null;
      for (const member of result.members) {
        if (members.has(member.user_id) || members.size >= cap) {
          return { members: [...members.values()], has_more: true };
        }
        members.set(member.user_id, member);
      }
      if (!result.has_more) return { members: [...members.values()], has_more: false };
      const next = page.result?.nextCursor;
      if (!paginate || !['number', 'string'].includes(typeof next) ||
          !String(next).trim() || String(next) === '0' || seen.has(String(next))) break;
      cursor = String(next);
      seen.add(cursor);
    }
    return { members: [...members.values()], has_more: true };
  }

  async listChatMembers(id, { limit = 100, prefer_native_names: preferNativeNames = false, mention_names: mentionNames } = {}) {
    const group = dwsQueryGroup(this.policy, id);
    const users = new Map();
    const bots = new Map();
    let hasMore = false;
    let partial = false;
    let first = true;
    const deadline = Date.now() + this.timeoutMs;
    // The action already requested a scoped roster. Match names only after
    // bounded full user pagination, not from the first 100 mixed entries.
    const targetNames = preferNativeNames && Array.isArray(mentionNames)
      ? new Set(mentionNames.map(name => name.trim())) : null;
    const userCap = targetNames ? 5000 : limit;
    const fallbackBudget = targetNames ? Math.min(3500, Math.floor(this.timeoutMs / 4)) : 0;
    let nativeUsersComplete = false;
    let userSnapshotsConflict = false;
    let combinedFailed = false;
    // Incomplete composite results can fall back only to the same authorized
    // group and the same connector profile, never to the model terminal.
    const pages = this.#queryDwsPages(
      ['+chat-members-list', '--conversation-id', group, '--single-page'], ['--member-types', 'user'],
      deadline - fallbackBudget);
    try {
      for (;;) {
        let step;
        try { step = await pages.next(); }
        catch (error) {
          if (!/^DingTalk DWS query (?:failed|timed out)/.test(error?.message ?? '')) throw error;
          combinedFailed = true;
          break;
        }
        if (step.done) break;
        const page = step.value;
        const result = dwsMemberPage(first ? page : { ...page, bots: [] }, group, this.policy.dws.userOpenId, Infinity);
        for (const member of result.members) (member.is_bot ? bots : users).set(member.user_id, member);
        first = false;
        partial ||= page.partial === true || (page.complete === false && page.hasMore !== true)
          || (Array.isArray(page.failures) && page.failures.length > 0);
        hasMore = result.has_more;
        if (users.size >= userCap) break;
      }
    } finally { await pages.return(); }
    if ((combinedFailed || partial || preferNativeNames === true) && Date.now() < deadline) {
      const result = await this.#nativeUsers(group, deadline, targetNames ? userCap : Infinity, Boolean(targetNames)).catch(error => {
        if (combinedFailed || /outside the requested group/.test(error.message)) throw error;
        return null;
      });
      if (result !== null) {
        if (targetNames && !result.has_more && result.members.length <= userCap) {
          const nativeIds = new Set(result.members.map(member => member.user_id));
          // A complete native list can fill an incomplete composite list, but
          // neither can prove uniqueness when their complete snapshots disagree.
          const compositeUsersComplete = !combinedFailed && !hasMore && !partial && users.size <= userCap;
          userSnapshotsConflict = [...users.keys()].some(id => !nativeIds.has(id)) ||
            (compositeUsersComplete && users.size !== nativeIds.size);
          nativeUsersComplete = !userSnapshotsConflict;
        }
        for (const member of result.members) {
          const existing = users.get(member.user_id);
          if (existing || users.size < userCap) {
            const name = member.name ?? existing?.name ?? null;
            const aliases = [...new Set([...(member.aliases ?? []), existing?.name].filter(alias => alias && alias !== name))];
            users.set(member.user_id, { ...member, name, ...(aliases.length ? { aliases } : {}) });
          }
        }
        hasMore ||= result.has_more || result.members.length > userCap;
        // A native user list cannot replace an unverified bot bucket.
        partial ||= combinedFailed;
        combinedFailed = false;
      }
    }
    if (combinedFailed && users.size === 0) throw new Error('DingTalk DWS member query could not finish');
    if (targetNames) {
      const members = [...users.values()].filter(member =>
        [member.name, ...(member.aliases ?? [])].some(name => targetNames.has(name)));
      const usersIncomplete = userSnapshotsConflict || (!nativeUsersComplete &&
        (combinedFailed || hasMore || partial || users.size > userCap));
      return { members: members.slice(0, limit), has_more: usersIncomplete || members.length > limit };
    }
    const members = [...users.values(), ...bots.values()];
    return { members: members.slice(0, limit), has_more: combinedFailed || hasMore || partial || members.length > limit };
  }

  async getMedia({ message_id: id }) {
    const { group, message } = parseMessageTarget(id);
    if (this.policy.route(group).channel !== 'dws') {
      throw new Error('DingTalk attachment downloads require a group enabled for DWS');
    }
    this.pruneMedia();
    return downloadDwsMedia(this.registry, this.policy.dws,
      { group, message, tempDir: this.config.tempDir, timeoutMs: Math.max(DWS_MEDIA_TIMEOUT_MS, this.config.sendTimeoutMs ?? 30_000) });
  }

  pruneMedia() {
    try {
      pruneDwsMedia(this.config.tempDir, this.config.retentionMs);
    } catch (error) {
      this.logger.warn('dingtalk_media_prune_failed', { error: safeError(error) });
    }
  }

  directRoute() {
    const config = this.policy.dws;
    return config?.directPeerOpenId ? { conversationId: config.directConversationId,
      peerOpenId: config.directPeerOpenId, selfOpenId: config.selfOpenId, tenantId: config.tenantId } : null;
  }

  startSubscription(onLine, onUnexpectedExit) {
    this.stopping = null;
    this.state = new DingTalkState(this.config.dataDir, this.policy.dws?.profile);
    this.state.configureDirectRoute(this.directRoute());
    this.onLine = onLine;
    this.onUnexpectedExit = onUnexpectedExit;
    this.dwsFailures = 0;
    this.dwsDegraded = false;
    this.streamDown = !this.policy.stream;
    // Also expire downloads left by an earlier DWS configuration.
    this.pruneMedia();
    if (this.policy.dws) {
      if (this.policy.dws.allGroups && !this.allGroupsWarned) {
        this.allGroupsWarned = true;
        this.logger.warn('dingtalk_dws_all_groups_enabled', {
          detail: 'Unlisted visible groups are received. Admitted messages may be stored in SQLite and synced to OpenViking memory.',
        });
      }
      this.startDws();
      if (this.policy.dws.directPeerOpenId) this.startDirectDws();
    }
    this.drain();
    if (this.policy.stream) {
      quietConsole(this.logger);
      this.startStream();
    }
  }

  startDws() {
    const dws = new DwsSubscription(this.registry, this.policy.dws, this.logger,
      (raw, group) => this.receiveDws(raw, group), (exit, teardownFailed) => {
        if (this.dws !== dws) return;
        this.dws = null;
        if (!teardownFailed && (this.stream?.connected || !this.streamDown)) {
          this.noteDwsFailure();
          this.dwsRetry = setTimeout(() => this.startDws(), DWS_RETRY_MS);
          this.dwsRetry.unref();
        } else {
          this.fail(exit);
        }
      }, () => {
        if (this.dws === dws) this.noteDwsHealthy();
      });
    this.dws = dws;
    dws.start(this.policy.dwsGroups);
  }

  startDirectDws() {
    const config = this.policy.dws;
    const state = this.state;
    const route = this.directRoute();
    const subscription = new DwsSubscription(this.registry, config, this.logger, (raw, _group, subscriptionId) => {
      if (this.directDws !== subscription || this.state !== state || !subscriptionId) return;
      const event = normalizeDirectMessage(raw, route);
      if (!event) return;
      try {
        if (!state.recordDirectInbound(route, event.message.id)) return;
      } catch (error) {
        this.logger.warn('dingtalk_direct_receipt_persist_failed', { error: safeError(error) });
        return;
      }
      this.onLine(JSON.stringify(event));
    }, (_exit, teardownFailed) => {
      if (this.directDws !== subscription || this.state !== state) return;
      this.directDws = null;
      if (teardownFailed) { this.logger.warn('dingtalk_direct_cleanup_failed'); return; }
      this.directRetry = setTimeout(() => { if (this.state === state) this.startDirectDws(); }, DWS_RETRY_MS);
      this.directRetry.unref();
    });
    this.directDws = subscription;
    subscription.startDirect(config.directPeerOpenId);
  }

  async replyDirect(id, content, key) {
    const { conversationId, message } = parseDirectMessageTarget(id);
    const config = this.policy.dws;
    const route = this.directRoute();
    if (!route || route.conversationId !== conversationId || content?.type !== 'markdown' ||
        typeof content.text !== 'string' || !this.state?.hasDirectInbound(route, id)) {
      throw new Error('DingTalk private reply is not allowed');
    }
    if (!this.directDws?.ready) return dwsNotSubmitted('direct_subscription_not_ready');
    const chat = directChatId(conversationId);
    if (this.config.dryRun) return { dry_run:true, chat_id:chat };
    const options = { route, text:content.text, key, cwd:this.config.projectDir,
      timeoutMs:this.config.sendTimeoutMs ?? 30_000 };
    const deadline = Date.now() + options.timeoutMs;
    const card = content.dws_fold === true
      ? await sendDwsFolded(this.registry, config, { ...options, quote:message })
      : null;
    if (card && card.delivery_state !== 'not_submitted') return { chat_id:chat, card_biz_id:card.bizId,
      ...(card.openMessageId ? { message_id:directMessageId(conversationId, card.openMessageId) } : {}) };
    if (card) {
      options.timeoutMs = deadline - Date.now();
      if (options.timeoutMs <= 0) return dwsNotSubmitted('delivery_time_budget');
    }
    const remote = await sendDwsDirect(this.registry, config, options);
    return { chat_id:chat, message_id:directMessageId(conversationId, remote),
      ...(card ? { delivery_format: 'markdown', delivery_fallback_reason: card.reason } : {}) };
  }

  noteDwsFailure() {
    this.dwsFailures += 1;
    if (this.dwsDegraded || this.dwsFailures < DWS_NOTICE_AFTER_FAILURES) return;
    this.dwsDegraded = true;
    this.logger.warn('dingtalk_dws_transport_degraded', { failures: this.dwsFailures });
  }

  noteDwsHealthy() {
    const failures = this.dwsFailures;
    this.dwsFailures = 0;
    if (!this.dwsDegraded) return;
    this.dwsDegraded = false;
    this.logger.info('dingtalk_dws_transport_recovered', { failures });
  }

  startStream() {
    const { clientId, clientSecret } = this.#credentials;
    const stream = new DWClient({ clientId, clientSecret, debug: false, keepAlive: true, subscriptions: [] });
    stream.registerCallbackListener(TOPIC_ROBOT, (callback) => {
      if (this.stream === stream) this.receive(callback);
    });
    this.stream = stream;
    void stream.connect();
    let downSince = Date.now();
    this.watch = setInterval(() => {
      if (stream.connected) { downSince = null; this.streamDown = false; return; }
      downSince ??= Date.now();
      if (this.streamDown || Date.now() - downSince < DOWN_LIMIT_MS) return;
      this.streamDown = true;
      const reason = `DingTalk Stream was disconnected for ${DOWN_LIMIT_MS / 1_000} seconds`;
      if (this.dws) {
        // The SDK already owns Stream reconnection. Keep that socket lifecycle
        // in place while DWS continues receiving.
        this.logger.warn('dingtalk_stream_disconnected', { reason });
      } else {
        this.fail({ code: 1, signal: null, stderr: reason });
      }
    }, WATCH_MS);
    this.watch.unref();
  }

  fail(exit) {
    const notify = this.onUnexpectedExit;
    void this.stop().then(
      () => notify(exit),
      (error) => notify({ ...exit, stderr: `${exit.stderr}; ${safeError(error)}` }),
    );
  }

  // A message is committed before DingTalk is acknowledged; one left
  // unacknowledged is delivered again. A callback that cannot be read is
  // acknowledged and dropped: a redelivery would read the same.
  receive(callback) {
    let event = null;
    try {
      event = normalizeMessage(callback, { botId: this.#credentials.robotCode });
    } catch {
      this.logger.warn('dingtalk_message_rejected');
    }
    try {
      if (event && this.policy.route(parseChatId(event.conversation.id)).channel !== 'stream') event = null;
      if (event) this.state.stage(event);
    } catch (error) {
      this.logger.warn('dingtalk_stage_failed', { error: safeError(error) });
      return;
    }
    this.stream?.socketCallBackResponse(callback.headers.messageId, null);
    if (event) this.drain();
  }

  // Staged messages to the Core, in order, each removed once written. One
  // whose group no longer takes the Stream is dropped.
  drain() {
    for (let rows; (rows = this.state.pending()).length;) {
      const done = [];
      try {
        for (const { seq, envelope } of rows) {
          const { channel } = this.policy.route(parseChatId(JSON.parse(envelope).conversation.id));
          if (channel === 'stream') this.onLine(envelope);
          done.push(seq);
        }
      } finally {
        this.state.deliveredMany(done);
      }
    }
  }

  sendMessage({ chat_id: chat, content, idempotency_key: key }) {
    return this.#sendToGroup(chat, parseChatId(chat), content, key);
  }

  replyMessage({ message_id: id, content, idempotency_key: key }) {
    if (typeof id === 'string' && id.startsWith('dtp_')) return this.replyDirect(id, content, key);
    const { group, message } = parseMessageTarget(id);
    return this.#sendToGroup(chatId(group), group, content, key, message);
  }

  receiveDws(raw, group) {
    if (!group) return;
    if (this.policy.route(group).channel !== 'dws') return;
    const state = this.state;
    const previous = this.dwsInbound.get(group);
    const stage = () => this.stageDws(raw, group, state);
    const next = (previous ? previous.then(stage) : stage()).catch((error) => {
      this.logger.warn('dingtalk_dws_stage_failed', { error: safeError(error) });
    });
    this.dwsInbound.set(group, next);
    return next.then(() => {
      if (this.dwsInbound.get(group) === next) this.dwsInbound.delete(group);
    });
  }

  // Preserve the group's delivery order; the Core decides which events wake the agent.
  async stageDws(raw, group, state) {
    if (this.state !== state) return;
    const { selfOpenId, sendAs, tenantId } = this.policy.dws;
    const event = normalizeDwsMessage(raw, { group, tenantId, selfOpenId,
      onSkippedContent: content => this.noteSkippedContent(group, contentKind(content)) });
    if (!event) return;
    if (event.actor.id === selfOpenId) {
      if (sendAs === 'robot') return;
      // A personal send can echo before the CLI returns its message ID.
      await Promise.allSettled([...this.dwsSends].filter(([, chat]) => chat === group).map(([send]) => send));
      if (this.state !== state || state.isDwsSent(event.message.id, Date.now() - DWS_SENT_RETENTION_MS)) return;
      // The user's own speech from another client is never an input.
      event.data.context_only = true;
    } else if (sendAs === 'user' && !event.data.addressed &&
        this.policy.dwsGroups.includes(group) && dwsMayContainMention(raw.content)) {
      // A flat @ marker may be typed text. Only a matching native metadata
      // record can turn it into an addressed event. Failure keeps normal delivery.
      try {
        const addressed = await dwsSelfMention(this.registry, this.policy.dws, {
          group, message: raw.message_id, sender: event.actor.id, timeoutMs: DWS_MENTION_LOOKUP_MS,
        });
        if (addressed) {
          event.message.mentions = [{ id: selfOpenId }];
          event.data.addressed = true;
        }
      } catch {
        this.logger.debug?.('dingtalk_dws_mention_lookup_unavailable', { group: opaqueRef(group) });
      }
      if (this.state !== state) return;
    }
    this.onLine(JSON.stringify(event));
  }

  noteSkippedContent(group, kind) {
    const key = `${group}:${kind}`;
    if (this.dwsContentSeen.has(key)) return;
    this.dwsContentSeen.add(key);
    this.logger.info('dingtalk_dws_content_skipped', { group: opaqueRef(group), content_type: kind });
  }

  async #sendToGroup(chat, group, content, key, message) {
    const route = this.policy.route(group);
    if (route.channel === 'off') throw new Error('DingTalk group is disabled');
    const useDwsUser = route.channel === 'dws' && this.policy.dws.sendAs === 'user';
    const file = content.type === 'file' ? content.path : null;
    if (content.mentions?.length && (!useDwsUser || message || content.type !== 'markdown')) {
      throw new Error('DingTalk mentions require a new Markdown message in an enabled DWS group');
    }
    if (file && !useDwsUser) throw new Error('DingTalk file delivery requires a DWS group with sendAs=user');
    const foldRequired = content.dws_fold_required === true;
    const richQuote = content.dws_rich_quote === true;
    if (richQuote && (!message || foldRequired || content.dws_fold_sections !== undefined)) {
      throw new Error('A rich DingTalk quote must reference its original message');
    }
    const atAll = content.dws_at_all === true;
    if (atAll && (!useDwsUser || !this.policy.dwsGroups.includes(group) || message || file ||
        content.type !== 'markdown' || content.mentions?.length || content.dws_fold || foldRequired)) {
      throw new Error('DingTalk @all is available only for new Markdown posts in explicitly configured DWS user groups');
    }
    const canFold = useDwsUser && this.policy.dwsGroups.includes(group) &&
      content.type === 'markdown' && !content.mentions?.length;
    if (foldRequired && (!canFold || (message && !content.dws_fold_sections))) {
      return dwsNotSubmitted('card_route_unsupported');
    }
    if (this.config.dryRun) return { dry_run: true, chat_id: chat };
    if (useDwsUser) {
      const state = this.state;
      const opts = { group, message: file ? undefined : message, text: content.text, file, key, mentions:content.mentions, atAll,
        cwd: this.config.projectDir, timeoutMs: this.config.sendTimeoutMs ?? 30_000 };
      const sending = (async () => {
        const deadline = Date.now() + opts.timeoutMs;
        let fallbackReason = richQuote && !canFold ? 'card_route_unsupported' : null;
        if (canFold && (richQuote || foldRequired)) {
          const card = await sendDwsFolded(this.registry, this.policy.dws, {
            ...opts, quote:message, force:foldRequired, sections:content.dws_fold_sections, visible:richQuote,
          });
          if (card.delivery_state !== 'not_submitted') return { id:card.openMessageId, card_biz_id:card.bizId };
          if (foldRequired) return card;
          fallbackReason = card.reason;
        }
        const remaining = deadline - Date.now();
        if (remaining <= 0) return dwsNotSubmitted('delivery_time_budget');
        return { id:await sendDws(this.registry, this.policy.dws, { ...opts, timeoutMs:remaining }),
          ...(fallbackReason ? { delivery_format: 'text', delivery_fallback_reason: fallbackReason } : {}) };
      })().then((result) => {
        if (result.delivery_state === 'not_submitted') return result;
        const { id, card_biz_id, ...delivery } = result;
        if (!id) return { chat_id:chat, card_biz_id };
        const encoded = messageId(group, id);
        if (state && this.state === state) {
          try {
            state.recordDwsSent(encoded, Date.now() - DWS_SENT_RETENTION_MS);
          } catch (error) {
            this.logger.warn('dingtalk_dws_record_send_failed', { error: safeError(error) });
          }
        }
        return { chat_id:chat, message_id:encoded, ...(card_biz_id ? { card_biz_id } : {}), ...delivery };
      });
      this.dwsSends.set(sending, group);
      try {
        return await sending;
      } finally {
        this.dwsSends.delete(sending);
      }
    }
    const processQueryKey = await sendGroup({ group, robotCode: this.#credentials.robotCode,
      text: content.text, timeoutMs: this.timeoutMs, token: await this.#accessToken() });
    return { chat_id: chat, process_query_key: processQueryKey,
      ...(richQuote ? { delivery_format: 'text', delivery_fallback_reason: 'card_route_unsupported' } : {}) };
  }

  stop() {
    return this.stopping ??= this.close();
  }

  async close() {
    clearTimeout(this.dwsRetry);
    clearTimeout(this.directRetry);
    clearInterval(this.watch);
    const { stream, state, dws, directDws } = this;
    this.directDws = null;
    this.stream = null;
    this.state = null;
    this.dws = null;
    this.dwsInbound.clear();
    const results = await Promise.allSettled([
      () => dws?.stop(), () => directDws?.stop(),
      () => stream?.disconnect(), () => state?.close(),
    ].map(async (stop) => stop()));
    const subscriptions = results.slice(0, 2).filter(result => result.status === 'rejected');
    const cleanup = results.slice(2);
    for (const result of cleanup) {
      if (result.status === 'rejected') this.logger.warn('dingtalk_stop_failed', { error: safeError(result.reason) });
    }
    if (subscriptions.length === 1) throw subscriptions[0].reason;
    if (subscriptions.length > 1) {
      throw new AggregateError(subscriptions.map(result => result.reason), 'DingTalk group and private subscriptions did not stop');
    }
  }
}
