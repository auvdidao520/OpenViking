// Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
// SPDX-License-Identifier: AGPL-3.0

import { eventMessage } from '../connectors/protocol.mjs';

// DingTalk ids are standard base64, and tool ids take no "/", so each one
// travels base64url-encoded. A message id carries its group, as Slack and
// OneBot ids do: a reply needs nothing but the id.
const encode = (value) => Buffer.from(value).toString('base64url');
const decode = (value) => Buffer.from(value, 'base64url').toString('utf8');

export const chatId = (conversationId) => `dtc_${encode(conversationId)}`;
export const messageId = (conversationId, msgId) => `dtm_${encode(conversationId)}.${encode(msgId)}`;

// DWS 1.0.70 projects file messages into its flattened content string.
export function dwsFileAttachment(content) {
  const match = typeof content === 'string' && /^\[文件\]\s+([^\r\n]+?)\s+fileId:\s*(\S{1,512})\s*$/.exec(content);
  return match ? { id: match[2], type: 'file', name: match[1] } : null;
}

export function dwsFileLabel(file, id) {
  return `[file name=${JSON.stringify(file.name)} message_id=${id}]`;
}

// DWS emits an inline Markdown placeholder. A media download verifies
// the resource against the authenticated message lookup, never text alone.
const DWS_IMAGE = /\[[^\[\]\r\n]{1,120}\]\(mediaId=([@$][A-Za-z0-9+/_=$@-]{1,511})\)/g;

// Flattened content is only a lookup hint, not identity evidence.
export function dwsMayContainMention(text) {
  return typeof text === 'string' && /[@＠]/.test(text.replace(DWS_IMAGE, ''));
}

export function dwsImageAttachments(text) {
  if (typeof text !== 'string') return [];
  const ids = [...new Set([...text.matchAll(DWS_IMAGE)].map(match => match[1]))];
  return ids.map(id => ({ id, type: 'image' }));
}

export const dwsImageLabel = id => '[image attachment message_id=' + id + ']';

export function dwsImageText(text, id) {
  return text.replace(DWS_IMAGE, () => dwsImageLabel(id));
}

// Flattened placeholders are hints, not authenticated download references.
export function dwsTextAttachmentHints(attachments) {
  return attachments.map(attachment => ({ ...attachment, verification: 'text_only' }));
}

export function dwsResourceKind(ref, imageIds = new Set()) {
  if (typeof ref?.resourceId !== 'string' || !ref.resourceId || ref.resourceId.length > 512) return null;
  if (ref.resourceIdType === 'fileId') return 'file';
  if (ref.resourceIdType === 'mediaId' && (ref.type === 'image' || imageIds.has(ref.resourceId))) return 'image';
  return null;
}

// The DingTalk openConversationId of a chat= or message_id= id.
export function parseChatId(id) {
  const match = /^dtc_([\w-]+)$/.exec(String(id ?? ''));
  if (!match) throw new Error('DingTalk chat_id must be a dtc_ group id');
  return decode(match[1]);
}

export function parseMessageTarget(id) {
  const match = /^dtm_([\w-]+)\.([\w-]+)$/.exec(String(id ?? ''));
  if (!match) throw new Error('DingTalk message_id must be a dtm_ message id');
  return { group: decode(match[1]), message: decode(match[2]) };
}

// A robot callback as a Core event: group text that mentions the bot, or
// null for anything else.
export function normalizeMessage(callback, { botId }) {
  const message = JSON.parse(callback.data);
  if (String(message.conversationType) !== '2' || message.msgtype !== 'text' || message.isInAtList === false) return null;
  const text = String(message.text?.content ?? '').trim();
  if (!text) return null;
  const id = messageId(message.conversationId, message.msgId);
  return eventMessage('dingtalk', {
    id: `message:${id}`,
    kind: 'message.created',
    occurred_at: Number(message.createAt),
    subject: { type: 'message', id },
    actor: { type: 'user', id: message.senderStaffId || message.senderId,
      ...(message.senderNick ? { name: message.senderNick } : {}) },
    content: { text },
    conversation: { type: 'group', id: chatId(message.conversationId), tenant_id: message.chatbotCorpId || null },
    message: { id, type: 'text', mentions: [{ id: botId }] },
    reply_route: { action: 'message.reply', input: { message_id: id } },
  });
}

// A flattened DWS event for a group message this Connector handles, before the
// content type is looked at. Lets the caller tell an unreadable content type
// from an event it never processes.
function dwsGroupTime(raw, group) {
  const time = raw?.event_time || raw?.timestamp;
  return ['user_im_message_receive_group', 'user_im_message_receive_group_all'].includes(raw?.type)
    && raw.conversation_id === group && Boolean(raw.message_id) && Boolean(raw.sender_open_dingtalk_id)
    && Number.isFinite(time) && time > 0 ? time : null;
}

// DWS emits a flattened personal event. The documented v1.0.69 output has no
// structured @ list, so a display name in content never creates a mention.
// A quote of the agent's own message is addressed to it, and only the
// Connector can tell: a robot send returns no message id the Core could match.
export function normalizeDwsMessage(raw, { group, tenantId, selfOpenId, onSkippedContent = () => {} }) {
  const time = dwsGroupTime(raw, group);
  if (time === null) return null;
  if (typeof raw.content !== 'string') {
    onSkippedContent(raw.content);
    return null;
  }
  const text = raw.content.trim();
  if (!text) return null;
  const id = messageId(group, raw.message_id);
  const file = dwsFileAttachment(text);
  const images = file ? [] : dwsImageAttachments(text);
  const quote = raw.quoted_message;
  const quoted = quote?.conversation_id === group && quote.message_id ? quote : null;
  const parent = quoted ? messageId(group, quoted.message_id) : null;
  const quotedFile = dwsFileAttachment(quoted?.content);
  const quotedImages = quotedFile ? [] : dwsImageAttachments(quoted?.content);
  const body = file ? dwsFileLabel(file, id) : images.length ? dwsImageText(text, id) : text;
  const attachmentHint = quotedFile ? dwsFileLabel(quotedFile, parent)
    : quotedImages.length ? dwsImageLabel(parent) : null;
  const attachments = dwsTextAttachmentHints(file ? [file] : images);
  return eventMessage('dingtalk', {
    id: `message:${id}`,
    kind: 'message.created',
    occurred_at: time,
    subject: { type: 'message', id },
    actor: { type: 'user', id: raw.sender_open_dingtalk_id, ...(raw.sender ? { name: raw.sender } : {}) },
    content: { text: attachmentHint ? body + '\nQuoted ' + attachmentHint : body,
      ...(attachments.length ? { attachments } : {}) },
    conversation: { type: 'group', id: chatId(group), tenant_id: tenantId },
    message: { id, type: file ? 'file' : images.length ? 'image' : 'text', mentions: [], ...(parent ? { parent_id: parent } : {}) },
    ...(selfOpenId && quoted?.sender_open_dingtalk_id === selfOpenId ? { data: { addressed: true } } : {}),
    reply_route: { action: 'message.reply', input: { message_id: id } },
  });
}

// Ordinary DWS quotes render as plain text. Detect formatting that cannot be
// preserved there without silently changing the reply into a new group post.
export function dwsNeedsRichText(text) {
  return /^(?:\s{0,3}(?:#{1,6}\s|>\s|\x60{3}|~{3}))|\*\*[^\n*]+\*\*|__[^\n_]+__|!?(?:\[[^\]\n]+\])\([^\n)]+\)|^\s*\|?.*\|\s*:?-{3,}:?\s*(?:\||$)/m.test(text);
}
