Tasks = {
	_id = "tasks",
}

function Tasks:new(area)
	local me = setmetatable({ _area = area }, { __index = self })
	me:layout()
	return me
end

function Tasks:layout()
	self._area = self._area:pad(ui.Pad(1, 1, 1, 3))
	self._chunks = ui.Layout()
		:direction(ui.Layout.HORIZONTAL)
		:constraints({
			ui.Constraint.Percentage(60),
			ui.Constraint.Percentage(40),
		})
		:split(self._area)
end

function Tasks:reflow() return { self } end

function Tasks:redraw()
	local elements = {}
	local snaps = cx.tasks.snaps
	local paused = cx.tasks.paused
	local cursor = cx.tasks.cursor + 1
	local n = #snaps

	for i, snap in ipairs(snaps) do
		local y = self._area.y + (i - 1) * 3
		if y >= self._area.bottom then
			break
		end

		elements[#elements + 1] = ui.Line({ self:icon(snap), snap.title }):area(self._area { y = y, h = 1 })

		if i == cx.tasks.cursor + 1 then
			elements[#elements] = elements[#elements]:style(th.tasks.hovered)
		end

		for _, e in ipairs(self:progress_redraw(snap, y + 1)) do
			elements[#elements + 1] = e
		end

		elements[#elements + 1] = ui.Bar(ui.Edge.LEFT)
			:area(ui.Rect {
				x = math.max(0, self._area.x - 2),
				y = y,
				w = self._area.w,
				h = 2,
			})
			:symbol("┃")

		if i == cx.tasks.cursor + 1 then
			elements[#elements] = elements[#elements]:style(th.tasks.hovered)
		end
	end

	for i, paused in ipairs(paused) do
		local y = self._area.y + n * 3 + (i - 1)
		if y >= self._area.bottom then
			break
		end

		elements[#elements + 1] = ui.Line({ "⏸ ", paused.title }):area(self._area { y = y, h = 1 })

		if cursor == n + i then
			elements[#elements] = elements[#elements]:style(th.tasks.hovered)
		end
	end

	if n + #paused > 0 then
		elements[#elements + 1] =
			ui.Line(self:hint(cursor, n, #paused)):fg("gray"):area(self._area { y = self._area.bottom, h = 1 })
	end

	return elements
end

function Tasks:hint(cursor, n, np)
	if cursor > n and cursor <= n + np then
		return "r resume · R restart · C cancel"
	elseif cursor <= n and cx.tasks.snaps[cursor].resumable then
		return "C cancel · P pause"
	else
		return "C cancel · Esc close"
	end
end

function Tasks:icon(snap)
	if snap.prog.kind == "FileCopy" then
		return "  "
	elseif snap.prog.kind == "FileMove" then
		return "  "
	elseif snap.prog.kind == "FileDelete" then
		return "  "
	elseif snap.prog.kind == "FileDownload" then
		return "  "
	elseif snap.prog.kind == "FileUpload" then
		return "  "
	else
		return "  "
	end
end

function Tasks:progress(snap)
	local p = snap.prog

	local label, count, failed
	if p.total_bytes then
		local percent = snap.running and snap.cooked and "Cleaning…" or string.format("%3d%%", math.floor(snap.percent))
		label = string.format("%s - %s / %s", percent, ya.readable_size(p.processed_bytes), ya.readable_size(p.total_bytes))
		if snap.speed == 0 and p.processed_bytes > 0 then
			label = label .. " - 0B/s"
		elseif snap.speed and snap.speed > 0 then
			local left = math.max(0, p.total_bytes - p.processed_bytes) / snap.speed
			label = string.format("%s - %s/s, %s left", label, ya.readable_size(snap.speed), ya.readable_duration(left))
		end
		count = string.format("%d/%d", p.succeeded_files, p.total_files)
		count = p.failed_files == 0 and count or string.format("%s, %d failed", count, p.failed_files)
		failed = snap.failed or p.failed_files > 0
	elseif p.kind == "FileDelete" then
		label = snap.percent and string.format("%3d%%", math.floor(snap.percent))
		count = string.format("%d/%d", p.succeeded, p.total)
		count = p.failed == 0 and count or string.format("%s, %d failed", count, p.failed)
		failed = snap.failed or p.failed > 0
	elseif p.kind == "Custom" and snap.percent then
		label = string.format("%3d%%", math.floor(snap.percent))
		if snap.speed and snap.speed > 0 then
			local left = math.max(0, p.workload - p.processed) / snap.speed
			label = string.format("%s - %d/s, %s left", label, snap.speed, ya.readable_duration(left))
		end
		count = string.format("%d/%d", p.succeeded, p.total)
		count = p.failed == 0 and count or string.format("%s, %d failed", count, p.failed)
		failed = snap.failed or p.failed > 0
	end

	return label, count, failed
end

function Tasks:status(snap)
	if snap.running then
		return snap.cooked and "Cleaning…" or "Running…"
	else
		return "Failed, press Enter to view log…"
	end
end

function Tasks:progress_redraw(snap, y)
	local label, count, failed = self:progress(snap)
	if not label then
		return {
			ui.Line(self:status(snap)):fg("gray"):area(self._chunks[1] { y = y, h = 1 }),
			ui.Line(count or ""):fg("gray"):area(self._chunks[2] { y = y, h = 1 }):align(ui.Align.RIGHT),
		}
	end

	return {
		ui.Gauge()
			:area(self._chunks[1] { y = y, h = 1 })
			:percent(snap.percent)
			:label(ui.Span(label):style(th.status.progress_label))
			:gauge_style(failed and th.status.progress_error or th.status.progress_normal),
		ui.Line(count):fg("gray"):area(self._chunks[2] { y = y, h = 1 }):align(ui.Align.RIGHT),
	}
end
