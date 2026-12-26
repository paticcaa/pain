import globe from '@snowui-design-system/resources/assets/icons/phosphor/regular/globe-simple.svg';
import cluster from '@snowui-design-system/resources/assets/icons/phosphor/regular/circles-four.svg';
import box from '@snowui-design-system/resources/assets/icons/phosphor/regular/folder-notch.svg';
import server from '@snowui-design-system/resources/assets/icons/phosphor/regular/database.svg';
import check from '@snowui-design-system/resources/assets/icons/phosphor/regular/check.svg';
import circle from '@snowui-design-system/resources/assets/icons/phosphor/regular/check-circle.svg';
import stop from '@snowui-design-system/resources/assets/icons/phosphor/regular/stop-circle.svg';
import play from '@snowui-design-system/resources/assets/icons/phosphor/regular/play-circle.svg';
import plus from '@snowui-design-system/resources/assets/icons/snowui/regular/add.svg';
import upload from '@snowui-design-system/resources/assets/icons/phosphor/regular/arrow-up.svg';
import back from '@snowui-design-system/resources/assets/icons/snowui/regular/arrow-line-left.svg';
import down from '@snowui-design-system/resources/assets/icons/snowui/regular/arrow-line-down.svg';
import right from '@snowui-design-system/resources/assets/icons/snowui/regular/arrow-line-right.svg';
import external from '@snowui-design-system/resources/assets/icons/phosphor/regular/arrow-square-out.svg';
import close from '@snowui-design-system/resources/assets/icons/snowui/regular/close.svg';
import edit from '@snowui-design-system/resources/assets/icons/phosphor/regular/pencil-simple-line.svg';
import refresh from '@snowui-design-system/resources/assets/icons/phosphor/regular/arrows-clockwise.svg';
import copy from '@snowui-design-system/resources/assets/icons/phosphor/regular/copy.svg';
import more from '@snowui-design-system/resources/assets/icons/snowui/regular/three-dots.svg';
import search from '@snowui-design-system/resources/assets/icons/snowui/regular/search.svg';
import filter from '@snowui-design-system/resources/assets/icons/phosphor/regular/funnel-simple.svg';
import trash from '@snowui-design-system/resources/assets/icons/phosphor/regular/trash.svg';
import alert from '@snowui-design-system/resources/assets/icons/phosphor/regular/warning.svg';
import info from '@snowui-design-system/resources/assets/icons/phosphor/regular/info.svg';
import clock from '@snowui-design-system/resources/assets/icons/phosphor/regular/clock-countdown.svg';
import pause from '@snowui-design-system/resources/assets/icons/phosphor/regular/pause.svg';
import overview from '@snowui-design-system/resources/assets/icons/phosphor/regular/squares-four.svg';
import performance from '@snowui-design-system/resources/assets/icons/phosphor/regular/pulse.svg';
import machines from '@snowui-design-system/resources/assets/icons/phosphor/regular/hard-drives.svg';
import instances from '@snowui-design-system/resources/assets/icons/phosphor/regular/terminal-window.svg';
import pools from '@snowui-design-system/resources/assets/icons/phosphor/regular/stack.svg';
import menu from '@snowui-design-system/resources/assets/icons/phosphor/regular/list.svg';

const icons = {
  globe, cluster, box, server, check, circle, stop, play, plus, upload, back, down, right,
  external, close, edit, refresh, copy, more, search, filter, trash, alert, info, clock, pause,
  overview, performance, machines, instances, pools, menu
};

// Only package assets are emitted as markup. Labels are separate, escaped text.
export function icon(name, size = 16) {
  return `<span aria-hidden="true" class="glyph glyph-${size}">${icons[name]}</span>`;
}
