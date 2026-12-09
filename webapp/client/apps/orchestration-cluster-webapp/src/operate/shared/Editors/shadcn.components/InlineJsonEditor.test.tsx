/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */

import {afterEach, describe, expect} from 'vitest';
import {userEvent} from 'vitest/browser';
import {cleanup, render} from 'vitest-browser-react';
import {it} from '#/vitest-modules/test-extend';
import {InlineJsonEditor} from './InlineJsonEditor';

describe('InlineJsonEditor', () => {
	afterEach(async () => {
		await cleanup();
	});

	it('should show a copy hint when hovering the value without repeating it in the description', async () => {
		const screen = await render(<InlineJsonEditor value='"value"' />);
		const value = screen.getByRole('button', {name: /^Copy value: /});

		await userEvent.hover(value);

		await expect.element(screen.getByRole('tooltip', {name: 'Copy to clipboard'})).toBeVisible();
		await expect.element(value).not.toHaveAccessibleDescription();
	});
});
