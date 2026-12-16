// Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
// SPDX-License-Identifier: AGPL-3.0

import assert from 'node:assert/strict';
import { test } from 'node:test';
import { dwsImageLabel, dwsImageText, normalizeDwsMessage } from '../src/dingtalk/events.mjs';
import { dwsHistoryPage } from '../src/dingtalk/queries.mjs';

test('DWS image placeholders carry the same unverified origin in live and historical messages', () => {
  const group = 'fixture-group';
  const message = 'fixture-message';
  const content = 'See [preview](mediaId=@resource)';
  const live = normalizeDwsMessage({
    type: 'user_im_message_receive_group', conversation_id: group, message_id: message,
    sender_open_dingtalk_id: 'fixture-user', content, event_time: 1_795_593_200_000,
  }, { group, tenantId: 'fixture-tenant' });
  const history = refs => dwsHistoryPage({ messages: [{
    conversationId: group, messageId: message, text: content, resourceRefs: refs,
  }] }, group, 'fixture-tenant').messages[0];
  assert.deepEqual(live.content.attachments, [{ id: '@resource', type: 'image', verification: 'text_only' }]);
  assert.deepEqual(history([]).attachments, live.content.attachments);
  assert.deepEqual(history([{ resourceId: '@resource', resourceIdType: 'mediaId', type: 'image' }]).attachments,
    [{ id: '@resource', type: 'image', verification: 'resource_ref' }]);
});

test('DWS image markers use the full upstream message_id token', () => {
  const id = 'dtm_example_group_and_message';
  assert.equal(dwsImageLabel(id), '[image attachment message_id=' + id + ']');
  assert.equal(dwsImageText('See [preview](mediaId=@resource)', id),
    'See [image attachment message_id=' + id + ']');
});
