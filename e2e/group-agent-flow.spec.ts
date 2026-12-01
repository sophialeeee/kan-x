import { expect, test } from '@playwright/test';

test('admin logs in, opens a group, and sees the agent tool steps', async ({ page }) => {
  await page.goto('/');
  await page.getByLabel('用户名').fill('admin');
  await page.getByLabel('密码').fill('admin');
  await page.getByRole('button', { name: /进入控制台/ }).click();
  await expect(page.getByRole('heading', { name: '服务账号' })).toBeVisible();

  const onlineCount = page.locator('.table-row .status-online');
  for (let attempt = 0; attempt < 4; attempt += 1) {
    if ((await onlineCount.count()) >= 2) break;
    const connectButtons = page.getByRole('button', { name: '连接', exact: true });
    await expect(connectButtons.first()).toBeVisible();
    await connectButtons.first().click();
    await expect.poll(() => onlineCount.count()).toBeGreaterThan(attempt);
  }
  await expect.poll(() => onlineCount.count(), { timeout: 30_000 }).toBeGreaterThanOrEqual(2);

  await page.getByRole('link', { name: /群组管理/ }).click();
  await expect(page.getByRole('heading', { name: '创建群组' })).toBeVisible();
  const gatewayGroupIds = page.locator('.group-card-title small');
  await expect.poll(() => gatewayGroupIds.count()).toBeGreaterThan(0);
  const priorGatewayGroupIds = await gatewayGroupIds.allTextContents();
  const creatorSelect = page.getByLabel('群主账号');
  await creatorSelect.selectOption({ index: 1 });
  await page.locator('.member-option input[type="checkbox"]').first().check();
  await page.getByRole('button', { name: '创建群组', exact: true }).click();

  await expect
    .poll(
      async () =>
        (await gatewayGroupIds.allTextContents()).find(
          (id) => !priorGatewayGroupIds.includes(id),
        ) ?? null,
      { timeout: 60_000 },
    )
    .not.toBeNull();
  const gatewayGroupId = (await gatewayGroupIds.allTextContents()).find(
    (id) => !priorGatewayGroupIds.includes(id),
  );
  if (!gatewayGroupId) throw new Error('The newly created group is not in the group list.');
  expect(gatewayGroupId).toMatch(/^grp_/);
  const groupCard = page.locator('.group-card').filter({ hasText: gatewayGroupId });
  const agentToggle = groupCard.getByLabel('启用 Agent');
  if (!(await agentToggle.isChecked())) await agentToggle.click();
  await expect(agentToggle).toBeChecked();
  await groupCard.getByRole('button', { name: '打开群聊' }).click();

  const inbound = await page.request.post(
    `http://localhost:4001/__dev/groups/${gatewayGroupId}/inbound`,
    {
      data: {
        senderPlatformUserId: 'external_playwright',
        text: 'Playwright 验收：请简短回复。',
        mediaUrl: 'http://localhost:4001/media/demo',
      },
    },
  );
  expect(inbound.status()).toBe(202);
  await expect(page.getByRole('heading', { name: '最近 Agent 运行' })).toBeVisible();
  const mediaDownload = page.getByRole('button', { name: '下载媒体附件' });
  await expect(mediaDownload).toBeVisible({ timeout: 60_000 });
  const downloadPromise = page.waitForEvent('download');
  await mediaDownload.click();
  expect((await downloadPromise).suggestedFilename()).toBe('group-message-media.png');
  await expect(page.locator('.group-agent-runs .agent-run-item').first()).toBeVisible({
    timeout: 60_000,
  });

  await page.getByRole('link', { name: /Agent 运行/ }).click();
  const step = page.locator('.agent-step').first();
  await expect(step).toBeVisible({ timeout: 60_000 });
  await expect(page.locator('.agent-step')).toContainText(
    /get_recent_messages|send_message|finish/,
  );
});
