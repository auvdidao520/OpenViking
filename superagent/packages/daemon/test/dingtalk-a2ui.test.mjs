// Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
// SPDX-License-Identifier: AGPL-3.0

import assert from 'node:assert/strict';
import test from 'node:test';
import { buildFoldedReply } from '../src/dingtalk/folded-reply.mjs';

test('two A2UI sections use independent panels and keep the lead visible', () => {
  const card = buildFoldedReply('Visible lead', { sections: [
    { title: 'First', markdown: 'First detail' },
    { title: 'Second', markdown: 'Second detail' },
  ] });
  assert.equal(card.kind, 'folded-card');
  const [surface, update] = JSON.parse(card.input).map(item => JSON.parse(item));
  const nodes = new Map(update.updateComponents.components.map(node => [node.id, node]));
  assert.deepEqual(nodes.get('root').children, ['lead', 'fold-0', 'fold-1']);
  for (let i = 0; i < 2; i++) {
    assert.equal(nodes.get('fold-' + i).component, 'CollapsiblePanel');
    assert.deepEqual(nodes.get('fold-' + i).children, ['body-' + i]);
    assert.equal(nodes.get('body-' + i).content.path, '/reply/section_' + i);
  }
  assert.deepEqual(surface.createSurface.dataModel.reply,
    { markdown: 'Visible lead', section_0: 'First detail', section_1: 'Second detail' });
});

test('a rich quote card keeps one visible Markdown block and no automatic folds', () => {
  const text = '**Result**: complete';
  const card = buildFoldedReply(text, { force: true, visible: true });
  assert.equal(card.kind, 'folded-card');
  assert.deepEqual(card.bodyIds, ['lead']);
  const [surface, update] = JSON.parse(card.input).map(item => JSON.parse(item));
  assert.equal(surface.createSurface.dataModel.reply.markdown, text);
  assert.deepEqual(update.updateComponents.components.map(node => node.component), ['Column', 'Markdown']);
  assert.equal(buildFoldedReply('![](image.png)', { force: true, visible: true }).kind, 'markdown');
  assert.equal(buildFoldedReply(text, { sections: [] }).kind, 'markdown');
});
