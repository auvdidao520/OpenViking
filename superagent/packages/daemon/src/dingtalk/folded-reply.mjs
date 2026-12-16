// Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
// SPDX-License-Identifier: AGPL-3.0

import { createHash } from 'node:crypto';
import { dwsNeedsRichText } from './events.mjs';

export const CATALOG = 'https://dingtalk.com/card/a2ui/catalogs/public/catalog.json';
export const DEFAULT_MIN_CHARS = 280;
const MAX_CARD_BYTES = 12 * 1024;
export const MAX_FOLD_SECTIONS = 6;
const UNSUPPORTED_MARKDOWN = /!\[|<\s*(?:img\b|@|a\b[^>]*\batId\b)/iu;
const ID = /^[A-Za-z0-9+$@_=./:-]{1,256}$/u;

function pickSummary(body) {
  let first = '', fence = null;
  for (const line of body.split(/\r?\n/u)) {
    const marker = /^\s{0,3}(\x60{3,}|~{3,})(.*)$/u.exec(line);
    if (fence) {
      if (marker && marker[1][0] === fence[0] && marker[1].length >= fence.length && !marker[2].trim()) fence = null;
      continue;
    }
    if (marker) { fence = marker[1]; continue; }
    if (/^\s{4,}|\t|^\s*>|^\s*<[^>]+>/u.test(line) || !/[\p{Letter}\p{Number}]/u.test(line)) continue;
    first=line; break;
  }
  const line = first.replace(/^\s*(?:#{1,6}|>|[-+*]|\d+[.)])\s+/u, '')
    .replace(/!?\[([^\]]*)\]\([^)]*\)/gu, '$1')
    .replace(/<[^>]*>|[*_\x60]/gu, '').replace(/\s+/gu, ' ').trim();
  if (!line) return '展开查看完整回复';
  const chunks = Array.from(new Intl.Segmenter('zh', { granularity:'grapheme' }).segment(line), x => x.segment);
  return chunks.length > 46 ? chunks.slice(0, 46).join('') + '…' : line;
}

// Normalize beginning-of-line bold labels without touching code or inline prose.
export function normalizeDingTalkMarkdown(text) {
  let fence = null;
  return text.split(/(\r?\n)/u).map((line, index) => {
    if (index % 2) return line;
    const marker = /^\s{0,3}(\x60{3,}|~{3,})(.*)$/u.exec(line);
    if (fence) {
      if (marker && marker[1][0] === fence[0] && marker[1].length >= fence.length && !marker[2].trim()) fence = null;
      return line;
    }
    if (marker) { fence = marker[1]; return line; }
    return line.replace(/^( {0,3}(?:(?:[-+*]|\d+[.)])[ \t]+)?)\*\*([\p{L}\p{N}][\p{L}\p{N} \t（）()、/-]{0,45}?)[ \t]*([：:])[ \t]*\*\*(?=\S)/u,
      '$1**$2**$3 ');
  }).join('');
}

export function buildFoldedReply(markdown, { force = false, minChars = DEFAULT_MIN_CHARS, sections, visible = false } = {}) {
  if (typeof markdown !== 'string' || !markdown.trim()) throw new TypeError('Reply Markdown must be non-empty');
  if (!Number.isInteger(minChars) || minChars < 1) throw new TypeError('minChars must be a positive integer');
  const unchanged = { kind:'markdown', markdown };
  markdown = normalizeDingTalkMarkdown(markdown);
  if (sections !== undefined) return buildSectionCard(markdown, sections, unchanged);
  if (visible) return buildSectionCard(markdown, [], unchanged, true);
  if (!force && [...markdown.trim()].length < minChars) return unchanged;
  // The old transport knows how to handle images and mentions; keep those semantics.
  if (UNSUPPORTED_MARKDOWN.test(markdown)) return unchanged;
  const summary = pickSummary(markdown);
  const surfaceId = 'reply-' + createHash('sha256').update(markdown, 'utf8').digest('hex').slice(0, 16);
  const messages = [
    { version:'v1.0', createSurface:{ surfaceId, catalogId:CATALOG, dataModel:{ reply:{ markdown } } } },
    { version:'v1.0', updateComponents:{ surfaceId, components:[
      { id:'root', component:'Column', children:['fold'] },
      { id:'fold', component:'CollapsiblePanel', title:summary, children:['body'], fallbackMarkdown:'详情见钉钉卡片' },
      { id:'body', component:'Markdown', content:{ path:'/reply/markdown' } },
    ] } },
  ];
  const input = JSON.stringify(messages.map(message => JSON.stringify(message)));
  if (Buffer.byteLength(input, 'utf8') > MAX_CARD_BYTES) return unchanged;
  return { kind:'folded-card', summary, markdown, surfaceId, input };
}

function buildSectionCard(markdown, sections, unchanged, visible = false) {
  if (!Array.isArray(sections) || (!visible && sections.length < 1) || sections.length > MAX_FOLD_SECTIONS ||
      UNSUPPORTED_MARKDOWN.test(markdown)) return unchanged;
  const reply = { markdown };
  const root = { id:'root', component:'Column', children:['lead'] };
  const components = [root,{ id:'lead', component:'Markdown', content:{ path:'/reply/markdown' } }];
  const bodyIds = visible ? ['lead'] : [];
  for (const [i, section] of sections.entries()) {
    if (typeof section?.title !== 'string' || !section.title.trim() || [...section.title].length > 46 ||
        /[\x00-\x1f<>]/u.test(section.title) || typeof section.markdown !== 'string' ||
        !section.markdown.trim() || UNSUPPORTED_MARKDOWN.test(section.markdown)) return unchanged;
    const panel = 'fold-' + i, body = 'body-' + i, binding = 'section_' + i;
    root.children.push(panel);
    reply[binding] = normalizeDingTalkMarkdown(section.markdown);
    bodyIds.push(body);
    const title = section.title.trim();
    components.push({ id:panel, component:'CollapsiblePanel', title, children:[body], fallbackMarkdown:title },
      { id:body, component:'Markdown', content:{ path:'/reply/' + binding } });
  }
  const surfaceId = 'reply-' + createHash('sha256').update(JSON.stringify([reply, components]), 'utf8').digest('hex').slice(0,16);
  const messages = [
    { version:'v1.0', createSurface:{ surfaceId, catalogId:CATALOG, dataModel:{ reply } } },
    { version:'v1.0', updateComponents:{ surfaceId, components } },
  ];
  const input = JSON.stringify(messages.map(message => JSON.stringify(message)));
  if (Buffer.byteLength(input,'utf8') > MAX_CARD_BYTES) return unchanged;
  return { kind:'folded-card', summary:pickSummary(markdown), markdown, surfaceId, input, bodyIds };
}

export function isDingTalkGroupMessage(messageId) {
  return String(messageId).startsWith('dtm_');
}

// Run the same card validation as the transport before the core reserves a
// delivery. The connector still constructs its own wire input.
export function prepareRequiredDingTalkFold(payload, sections) {
  if (payload.type !== 'markdown' || payload.mentions?.length ||
      buildFoldedReply(payload.text, { force:true, sections }).kind !== 'folded-card') return null;
  return { ...payload, dws_fold:true, dws_fold_required:true,
    ...(sections === undefined ? {} : { dws_fold_sections:sections }) };
}

// The caller supplies the authenticated event it is answering and decides
// whether presentation is allowed. Only the adapter interprets DingTalk IDs
// and chooses between a visible rich quote and a folded private reply.
export function selectDingTalkReplyPresentation(row, messageId, markdown) {
  if (row?.kind !== 'message.created' || row.message_id !== messageId ||
      typeof markdown !== 'string' || !markdown.trim()) return null;
  if (isDingTalkGroupMessage(messageId)) {
    return dwsNeedsRichText(markdown)
      ? { flags:{ dws_rich_quote:true }, keyTag:'dingtalk-rich-quote' }
      : null;
  }
  if (typeof row.content !== 'string' || !row.content.trim() ||
      /(?:^|\s)\/[\p{Letter}][\p{Letter}\d_-]*(?:\s|$)/u.test(row.content.trim()) ||
      buildFoldedReply(markdown).kind !== 'folded-card') return null;
  return { flags:{ dws_fold:true } };
}

// The connector supplies these IDs, never the model. The dry run must echo the
// exact target and the exact optional quote before a write is allowed.
export function cardCreateArgs({ group, peer, quote, card }) {
  const valid = x => typeof x === 'string' && ID.test(x) && !x.startsWith('-');
  if ((group !== undefined) === (peer !== undefined) || !valid(group ?? peer) ||
      (quote !== undefined && !valid(quote)) || card?.kind !== 'folded-card') {
    throw new Error('DingTalk card has no authorized destination');
  }
  return ['chat','message','send-a2ui-card',
    group === undefined ? '--open-dingtalk-id' : '--conversation-id', group ?? peer,
    '--content','-','--summary',card.summary,'--support-forward=false',
    ...(quote === undefined ? [] : ['--reference-open-message-id',quote])];
}

export function checkCreatePreview(result, { group, peer, quote }) {
  const a = result?.arguments;
  if (result?.tool !== 'create_and_send_a2ui_card' || result.dry_run !== true || result.executed !== false ||
      !a || a.flowStatus !== 'PROCESSING' || a.supportForward !== false ||
      a.openConversationId !== group || a.receiverOpenDingTalkId !== peer ||
      (quote === undefined ? Object.hasOwn(a,'replyTo') : a.replyTo?.referenceOpenMessageId !== quote)) {
    throw new Error('DingTalk card preview did not match the destination or quote');
  }
}

export function cardFinishArgs(bizId, surfaceId, bodyIds = ['body']) {
  if (typeof bizId !== 'string' || !ID.test(bizId) || bizId.startsWith('-')) throw new Error('Unconfirmed DingTalk card ID');
  return {
    args: ['chat','message','update-a2ui-card','--biz-id',bizId,'--content','-','--flow-status','FINISH',
      '--a2ui-annotations',JSON.stringify(bodyIds.map(componentId => ({surfaceId,componentId,type:'artifact'})))],
    input: JSON.stringify([JSON.stringify({version:'v1.0',updateDataModel:{surfaceId,path:'/reply/state',value:'finished'}})]),
  };
}

export function acceptedCard(result, {group, peer, conversationId, quote}) {
  const a = result?.result ?? result?.data ?? result;
  const b = a?.bizId ?? a?.bizCardId;
  const expectedChat = group ?? conversationId;
  if (!a || result.error || result.success === false || a.success === false || a.error || result.dry_run === true || result.executed === false ||
      typeof b !== 'string' || !ID.test(b) || b.startsWith('-') ||
      (a.openConversationId != null && a.openConversationId !== expectedChat) ||
      (a.receiverOpenDingTalkId != null && a.receiverOpenDingTalkId !== peer) ||
      (a.replyTo != null && a.replyTo.referenceOpenMessageId !== quote)) {
    throw new Error('DingTalk did not confirm card creation; do not resend');
  }
  const m = a.openMessageId;
  return {bizId:b, ...(typeof m === 'string' && ID.test(m) && !m.startsWith('-') ? {openMessageId:m} : {})};
}

export function checkFinished(result, bizId) {
  const a = result?.result ?? result?.data ?? result;
  const id = a?.bizId ?? a?.bizCardId;
  if (!a || result.error || result.success === false || a.error || a.success === false ||
      result.dry_run === true || result.executed === false ||
      (a.flowStatus != null && !['FINISH', 3, '3'].includes(a.flowStatus)) ||
      (id != null && id !== bizId) || (id !== bizId && a !== true && a.success !== true && result.success !== true)) {
    throw new Error('DingTalk did not confirm card completion; do not resend');
  }
}
