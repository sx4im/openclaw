export const SECTION_ORDER_CHANGED =
  "Section order changed. The complete current system prompt below replaces all earlier sections and their order.\n\n";

export const OPENING_TEXT = "the opening text";

export function splitPromptSections(text: string): string[] {
  return text.split(/(?=^## )/m).filter((section) => section.trim());
}

function promptSections(text: string) {
  const sections = new Map<string, string[]>();
  const order = new Set<string>();
  for (const section of text.split(/(?=^## )/m)) {
    const lineEnd = section.indexOf("\n");
    const heading = section.startsWith("## ")
      ? section.slice(0, lineEnd < 0 ? section.length : lineEnd)
      : "";
    const group = sections.get(heading) ?? [];
    order.add(JSON.stringify([heading, group.length]));
    group.push(section);
    sections.set(heading, group);
  }
  return { sections, order };
}

export function promptDelta(previous: string, current: string): string[] {
  const before = promptSections(previous);
  const after = promptSections(current);
  const beforeOrder = [...before.order].filter((heading) => after.order.has(heading));
  const afterOrder = [...after.order].filter((heading) => before.order.has(heading));
  const ambiguous = [...after.sections].some(([heading, group]) => {
    const count = before.sections.get(heading)?.length ?? 0;
    return count > 0 && count !== group.length && Math.max(count, group.length) > 1;
  });
  if (ambiguous || beforeOrder.some((heading, index) => heading !== afterOrder[index])) {
    return [SECTION_ORDER_CHANGED + current];
  }
  const sections: string[] = [];
  const headings = [...after.sections.keys()];
  const lastKept = headings.findLastIndex((heading) => before.sections.has(heading));
  for (const [index, [heading, group]] of [...after.sections].entries()) {
    const section = group.join("");
    if (!before.sections.has(heading) && index < lastKept) {
      sections.push(
        `${section.trimEnd()}\n(Placed ${index ? `after ${headings[index - 1] || OPENING_TEXT}` : "first"}.)`,
      );
    } else if (before.sections.get(heading)?.join("") !== section) {
      sections.push(section);
    }
    before.sections.delete(heading);
  }
  for (const heading of before.sections.keys()) {
    sections.push(`${heading}\n(removed)`);
  }
  return sections;
}
