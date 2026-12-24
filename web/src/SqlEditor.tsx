import { forwardRef, useEffect, useImperativeHandle, useRef } from "react";
import { editor, KeyCode, KeyMod } from "monaco-editor/editor.js";
import "monaco-editor/features/register.all.js";
import "monaco-editor/languages/definitions/sql/register.js";
import "graphiql/setup-workers/vite";

export interface SqlEditorHandle {
  query: () => string;
  focus: () => void;
}

const theme = "probe-sql";
editor.defineTheme(theme, {
  base: "vs-dark",
  inherit: true,
  rules: [
    { token: "keyword", foreground: "64D9BF" },
    { token: "number", foreground: "E7B97A" },
    { token: "string", foreground: "E7B97A" },
    { token: "string.sql", foreground: "E7B97A" },
    { token: "predefined.sql", foreground: "A9C5DB" },
    { token: "number.sql", foreground: "E7B97A" },
    { token: "comment", foreground: "748A9B", fontStyle: "italic" },
    { token: "operator", foreground: "A9C5DB" },
  ],
  colors: {
    "editor.background": "#131A22",
    "editor.foreground": "#E2EAF1",
    "editorLineNumber.foreground": "#667B8E",
    "editorLineNumber.activeForeground": "#B8CEDD",
    "editor.lineHighlightBackground": "#1B2630",
    "editor.selectionBackground": "#355C58",
    "editorCursor.foreground": "#62D9BF",
    "editorIndentGuide.background1": "#283846",
    "editorIndentGuide.activeBackground1": "#425767",
    "editorBracketMatch.background": "#203532",
    "editorBracketMatch.border": "#62D9BF",
  },
});

const SqlEditor = forwardRef<
  SqlEditorHandle,
  {
    value: string;
    onChange: (value: string) => void;
    onRun: () => void;
    onSelection: (selected: boolean) => void;
  }
>(function SqlEditor({ value, onChange, onRun, onSelection }, ref) {
  const host = useRef<HTMLDivElement>(null);
  const instance = useRef<editor.IStandaloneCodeEditor | null>(null);
  const callbacks = useRef({ onChange, onRun, onSelection });
  callbacks.current = { onChange, onRun, onSelection };
  const initialValue = useRef(value);
  useImperativeHandle(
    ref,
    () => ({
      query: () => {
        const current = instance.current;
        const selection = current?.getSelection();
        return (
          (selection && !selection.isEmpty()
            ? current?.getModel()?.getValueInRange(selection)
            : current?.getValue()) ?? value
        );
      },
      focus: () => instance.current?.focus(),
    }),
    [value],
  );

  useEffect(() => {
    if (!host.current) return;
    const current = editor.create(host.current, {
      value: initialValue.current,
      language: "sql",
      theme,
      automaticLayout: true,
      minimap: { enabled: false },
      fontFamily: '"Cascadia Code", "SFMono-Regular", Consolas, monospace',
      fontSize: 14,
      lineHeight: 23,
      tabSize: 2,
      scrollBeyondLastLine: false,
      padding: { top: 16, bottom: 16 },
      renderLineHighlight: "all",
      wordWrap: "on",
      ariaLabel: "SQL editor",
      roundedSelection: false,
      scrollbar: { verticalScrollbarSize: 10, horizontalScrollbarSize: 10 },
      overviewRulerLanes: 0,
    });
    instance.current = current;
    const change = current.onDidChangeModelContent(() =>
      callbacks.current.onChange(current.getValue()),
    );
    const selection = current.onDidChangeCursorSelection((event) =>
      callbacks.current.onSelection(!event.selection.isEmpty()),
    );
    current.addCommand(KeyMod.CtrlCmd | KeyCode.Enter, () =>
      callbacks.current.onRun(),
    );
    return () => {
      change.dispose();
      selection.dispose();
      current.getModel()?.dispose();
      current.dispose();
      instance.current = null;
    };
  }, []);

  useEffect(() => {
    if (instance.current && instance.current.getValue() !== value) {
      instance.current.setValue(value);
      callbacks.current.onSelection(false);
    }
  }, [value]);

  return <div className="sql-editor-host" ref={host} />;
});

export default SqlEditor;
