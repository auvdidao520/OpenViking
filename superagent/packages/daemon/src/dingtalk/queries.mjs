// Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
// SPDX-License-Identifier: AGPL-3.0

import { chatId, dwsFileAttachment, dwsFileLabel, dwsImageAttachments, dwsImageLabel, dwsImageText, dwsResourceKind, dwsTextAttachmentHints, messageId, parseChatId } from './events.mjs';

export function dwsQueryGroup(policy, id) {
  if (!id) throw new Error('DingTalk DWS queries require chat_id');
  const group = parseChatId(id);
  if (policy.route(group).channel !== 'dws') {
    throw new Error('DingTalk queries require a group enabled for DWS');
  }
  return group;
}

function rows(page, key) {
  if (!Array.isArray(page?.[key])) throw new Error(`DingTalk DWS query returned invalid ${key} array`);
  return page[key];
}

export function dwsChatPage(page, policy, query, limit) {
  const needle = query.toLowerCase();
  const chats = rows(page, 'groups').filter(group => policy.route(group.conversationId).channel === 'dws'
    && (group.name ?? '').toLowerCase().includes(needle))
    .map(group => ({
      chat_id: chatId(group.conversationId), name: group.name ?? null, chat_status: 'normal',
      tenant_key: policy.dws.tenantId,
    }));
  return { chats: chats.slice(0, limit), has_more: chats.length > limit || incomplete(page) };
}

export function dwsHistoryPage(page, group, tenantId) {
  const id = chatId(group);
  const messages = rows(page, 'messages').flatMap(message => {
    if (message.conversationId !== group) throw new Error('DingTalk DWS returned a message outside the requested group');
    const fallback = dwsFileAttachment(message.text);
    const inline = dwsImageAttachments(message.text);
    const inlineIds = new Set(inline.map(image => image.id));
    const listed = (message.resourceRefs ?? []).flatMap(ref => {
      const type = dwsResourceKind(ref, inlineIds);
      return type ? [{ id: ref.resourceId, type, verification: 'resource_ref', ...(ref.name ? { name: ref.name } : {}) }] : [];
    });
    // A provider reference wins for the same ID, but other text-only
    // placeholders still belong in the history view as unverified hints.
    const byId = new Map(listed.map(attachment => [attachment.id, attachment]));
    for (const attachment of dwsTextAttachmentHints(fallback ? [fallback] : inline)) {
      if (!byId.has(attachment.id)) byId.set(attachment.id, attachment);
    }
    const attachments = [...byId.values()];
    const message_id = messageId(group, message.messageId);
    const text = typeof message.text === 'string' && !fallback ? dwsImageText(message.text, message_id) : '';
    if (!text && !attachments.length) return [];
    const attachmentLabels = [
      ...(attachments.some(x => x.type === 'image') && !inline.length ? [dwsImageLabel(message_id)] : []),
      ...attachments.filter(x => x.type === 'file').map(file => dwsFileLabel(file, message_id)),
    ];
    return [{
      message_id,
      chat_id: id,
      tenant_key: tenantId,
      conversation: { id, type: 'group', tenant_id: tenantId },
      create_time: message.createTime,
      msg_type: attachments.some(x => x.type === 'file') ? 'file' : attachments.length ? 'image' : 'text',
      sender: { id: message.senderId ?? null, name: message.sender ?? null, type: 'unknown' },
      content: [text, ...attachmentLabels].filter(Boolean).join('\n'),
      ...(attachments.length ? { attachments } : {}),
    }];
  });
  return { chat_id: id, messages, has_more: incomplete(page) };
}

export function dwsMemberPage(page, group, userId, limit) {
  if (page.conversationId !== group) throw new Error('DingTalk DWS returned members outside the requested group');
  const members = [...rows(page, 'users').map(member => dwsMember(member, false, userId)),
    ...rows(page, 'bots').map(member => dwsMember(member, true, userId))];
  return { members: members.slice(0, limit), has_more: members.length > limit || incomplete(page) };
}

function dwsMember(member, isBot, userId) {
  return { user_id: member.openDingtalkId, name: member.name ?? null, is_bot: isBot,
    is_self: isBot ? false : userId ? member.openDingtalkId === userId : null, deleted: null };
}

function incomplete(page) {
  return page.hasMore === true || page.partial === true || page.complete === false
    || (Array.isArray(page.failures) && page.failures.length > 0);
}

// The combined DWS roster can mark its user branch incomplete even when the
// underlying authenticated group-member API works. Parse that API separately.
export function dwsNativeMemberPage(page, group, userId, limit) {
  const result = page?.result;
  if (page?.success !== true || !result || !Array.isArray(result.list)) {
    return null;
  }
  if (result.openConversationId != null && result.openConversationId !== group) {
    throw new Error('DingTalk DWS returned members outside the requested group');
  }
  const members = new Map();
  let malformed = false;
  for (const row of result.list) {
    const id = row?.openDingtalkId;
    if (typeof id !== 'string' || !id.trim()) { malformed = true; continue; }
    if (row.openConversationId != null && row.openConversationId !== group) {
      throw new Error('DingTalk DWS returned members outside the requested group');
    }
    const labels = [...new Set([row.memberGroupNick, row.memberNick]
      .filter(value => typeof value === 'string' && value.trim()).map(value => value.trim()))];
    const [name, ...aliases] = labels;
    if (members.has(id)) malformed = true;
    members.set(id, { user_id: id, name: name ?? null, ...(aliases.length ? { aliases } : {}), is_bot: false,
      is_self: userId ? id === userId : null, deleted: null });
  }
  return { members: [...members.values()].slice(0, limit),
    has_more: result.hasMore !== false || malformed || members.size > limit };
}
