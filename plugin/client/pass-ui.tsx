import { Pressable, Text, View } from "react-native";
import type { PluginScreenProps } from "@getpaseo/plugin/client";

type Colors = PluginScreenProps["theme"]["colors"];

export const PASS_BRASS = "#c4a15d";
export const PASS_BRASS_TEXT_LIGHT = "#785a24";
export const PASS_BRASS_TEXT_DARK = "#d7b377";
export const PASS_BRASS_BORDER = "rgba(196, 161, 93, 0.45)";
export const PASS_BRASS_TINT = "rgba(196, 161, 93, 0.13)";
export const HEAT_LAMP_TINT = "rgba(245, 176, 56, 0.09)";
export const EXCLUSIVE_VIOLET = "#8b5cf6";
export const EXCLUSIVE_VIOLET_LIGHT = "#6d28d9";
export const EXCLUSIVE_VIOLET_DARK = "#a78bfa";
export const EXCLUSIVE_TINT = "rgba(139, 92, 246, 0.11)";

function parseHexRgb(color: string | undefined): [number, number, number] | null {
  if (!color) return null;
  const trimmed = color.trim();
  const six = /^#([0-9a-f]{2})([0-9a-f]{2})([0-9a-f]{2})/i.exec(trimmed);
  if (six) {
    return [
      Number.parseInt(six[1], 16) / 255,
      Number.parseInt(six[2], 16) / 255,
      Number.parseInt(six[3], 16) / 255,
    ];
  }
  const three = /^#([0-9a-f])([0-9a-f])([0-9a-f])$/i.exec(trimmed);
  if (three) {
    return [
      Number.parseInt(three[1] + three[1], 16) / 255,
      Number.parseInt(three[2] + three[2], 16) / 255,
      Number.parseInt(three[3] + three[3], 16) / 255,
    ];
  }
  return null;
}

/** Detect dark theme from foreground luminance (WCAG relative luminance). */
export function isDarkTheme(c: Pick<Colors, "foreground"> | undefined): boolean {
  const rgb = parseHexRgb(c?.foreground);
  if (!rgb) return true;
  const [r, g, b] = rgb.map((v) => (v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4));
  return 0.2126 * r + 0.7152 * g + 0.0722 * b > 0.25;
}

/** Theme-aware champagne-brass text color (>=5.4:1 contrast on light and dark surfaces). */
export function passBrassText(c: Pick<Colors, "foreground"> | undefined): string {
  return isDarkTheme(c) ? PASS_BRASS_TEXT_DARK : PASS_BRASS_TEXT_LIGHT;
}

/** Theme-aware whole-builder exclusive violet text color (>=6:1 contrast on light and dark surfaces). */
export function exclusiveAccent(c: Pick<Colors, "foreground"> | undefined): string {
  return isDarkTheme(c) ? EXCLUSIVE_VIOLET_DARK : EXCLUSIVE_VIOLET_LIGHT;
}

export type PassButtonVariant = "primary" | "secondary" | "subtle" | "warning" | "danger" | "active";

/** Shared 44pt accessible button with consistent press feedback and visual hierarchy. */
export function PassButton({
  label,
  onPress,
  c,
  variant = "secondary",
  accessibilityLabel,
  accessibilityHint,
  disabled = false,
  selected,
  busy,
}: {
  label: string;
  onPress: () => void;
  c: Colors;
  variant?: PassButtonVariant;
  accessibilityLabel?: string;
  accessibilityHint?: string;
  disabled?: boolean;
  selected?: boolean;
  busy?: boolean;
}) {
  const isPrimary = variant === "primary";
  const isDanger = variant === "danger";
  const isWarning = variant === "warning";
  const isActive = variant === "active";
  const isSubtle = variant === "subtle";
  const bg = isPrimary
    ? c.accent
    : isDanger
      ? c.statusDanger
      : isWarning
        ? c.statusWarning
        : isSubtle
          ? "transparent"
          : c.surface2;
  const fg = isPrimary || isDanger || isWarning ? c.accentForeground : c.foreground;
  const borderColor = isPrimary
    ? c.accent
    : isDanger
      ? c.statusDanger
      : isWarning
        ? c.statusWarning
        : isActive
          ? c.accent
          : c.border;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={accessibilityLabel ?? label}
      accessibilityHint={accessibilityHint}
      accessibilityState={{
        disabled: Boolean(disabled),
        ...(selected !== undefined ? { selected } : isActive ? { selected: true } : {}),
        ...(busy !== undefined ? { busy } : {}),
      }}
      disabled={disabled}
      onPress={onPress}
      style={({ pressed }) => ({
        alignSelf: "flex-start",
        justifyContent: "center",
        alignItems: "center",
        minHeight: 44,
        minWidth: 44,
        paddingHorizontal: 13,
        borderRadius: 8,
        backgroundColor: bg,
        borderWidth: 1,
        borderColor,
        opacity: disabled ? 0.48 : pressed ? 0.72 : 1,
      })}
    >
      <Text
        accessible={false}
        style={{
          color: fg,
          fontWeight: isPrimary || isActive || isDanger || isWarning ? "700" : "600",
          fontSize: 13,
        }}
      >
        {label}
      </Text>
    </Pressable>
  );
}

export type BurnerState = "firing" | "holding" | "cold";

/** Minimal architectural cloche / pass-bell emblem built from pure React Native Views. */
export function PassClocheMark() {
  return (
    <View
      accessibilityElementsHidden
      importantForAccessibility="no-hide-descendants"
      style={{ width: 22, height: 19, alignItems: "center", justifyContent: "flex-end", marginRight: 8 }}
    >
      {/* Finial knob */}
      <View
        style={{
          width: 4,
          height: 4,
          borderRadius: 2,
          backgroundColor: PASS_BRASS,
          marginBottom: -1,
        }}
      />
      {/* Parabolic cloche dome */}
      <View
        style={{
          width: 17,
          height: 10,
          borderTopLeftRadius: 9,
          borderTopRightRadius: 9,
          borderWidth: 1.6,
          borderBottomWidth: 0,
          borderColor: PASS_BRASS,
          backgroundColor: PASS_BRASS_TINT,
          alignItems: "flex-start",
          paddingLeft: 3,
          paddingTop: 2,
        }}
      >
        {/* Subtle metallic glint */}
        <View
          style={{
            width: 3.5,
            height: 2,
            borderRadius: 1,
            backgroundColor: PASS_BRASS,
            opacity: 0.8,
          }}
        />
      </View>
      {/* Platter rim */}
      <View
        style={{
          width: 21,
          height: 2,
          borderRadius: 1,
          backgroundColor: PASS_BRASS,
        }}
      />
      {/* Platter foot */}
      <View
        style={{
          width: 12,
          height: 1.5,
          borderRadius: 1,
          backgroundColor: PASS_BRASS,
          opacity: 0.65,
          marginTop: 1.5,
        }}
      />
    </View>
  );
}

/** 2.5px brushed champagne-brass kitchen pass rail crowning major sections. */
export function PassRailRule({ marginBottom = 10 }: { marginBottom?: number }) {
  return (
    <View
      accessibilityElementsHidden
      style={{
        height: 2.5,
        borderRadius: 999,
        backgroundColor: PASS_BRASS,
        opacity: 0.85,
        marginBottom,
      }}
    />
  );
}

/** Crisp brushed-brass brigade / pass pill tag. */
export function PassTag({ label, c }: { label: string; c?: Pick<Colors, "foreground"> }) {
  return (
    <View
      style={{
        paddingHorizontal: 7,
        paddingVertical: 2,
        borderRadius: 999,
        borderWidth: 1,
        borderColor: PASS_BRASS_BORDER,
        backgroundColor: PASS_BRASS_TINT,
      }}
    >
      <Text
        style={{
          color: passBrassText(c),
          fontSize: 11,
          fontWeight: "800",
          letterSpacing: 0.7,
        }}
      >
        {label}
      </Text>
    </View>
  );
}

/** Brass-tinted dashed thermal-chit separator beneath card headers. */
export function ChitDivider({ marginVertical = 7 }: { marginVertical?: number }) {
  return (
    <View
      accessibilityElementsHidden
      style={{
        borderBottomWidth: 1,
        borderStyle: "dashed",
        borderColor: PASS_BRASS_BORDER,
        marginVertical,
      }}
    />
  );
}

/** Concentric geometric induction burner ring for shared builder gate slots. */
export function InductionBurner({ state, c }: { state: BurnerState; c: Colors }) {
  const color =
    state === "firing"
      ? c.accent
      : state === "holding"
        ? c.statusWarning
        : c.foregroundMuted;
  const ringStyle = state === "holding" ? ("dashed" as const) : ("solid" as const);
  const opacity = state === "cold" ? 0.42 : 1;

  return (
    <View
      accessibilityElementsHidden
      style={{
        width: 24,
        height: 24,
        borderRadius: 12,
        borderWidth: 1.5,
        borderStyle: ringStyle,
        borderColor: color,
        alignItems: "center",
        justifyContent: "center",
        opacity,
        marginRight: 8,
      }}
    >
      <View
        style={{
          width: 15,
          height: 15,
          borderRadius: 8,
          borderWidth: 1.5,
          borderStyle: ringStyle,
          borderColor: color,
          alignItems: "center",
          justifyContent: "center",
        }}
      >
        <View
          style={{
            width: 5,
            height: 5,
            borderRadius: 3,
            backgroundColor: color,
          }}
        />
      </View>
    </View>
  );
}

/** Compact 12×12 induction coil dot+ring rendered inside Node 03 ("The Range") slot pips. */
export function MiniBurner({ state, c }: { state: BurnerState; c: Colors }) {
  const color =
    state === "firing"
      ? c.accent
      : state === "holding"
        ? c.statusWarning
        : c.foregroundMuted;
  return (
    <View
      accessibilityElementsHidden
      style={{
        width: 12,
        height: 12,
        borderRadius: 6,
        borderWidth: 1.25,
        borderStyle: state === "holding" ? "dashed" : "solid",
        borderColor: color,
        alignItems: "center",
        justifyContent: "center",
        opacity: state === "cold" ? 0.45 : 1,
        marginRight: 4,
      }}
    >
      <View
        style={{
          width: 4,
          height: 4,
          borderRadius: 2,
          backgroundColor: color,
        }}
      />
    </View>
  );
}

/** Linked double-coil plum-violet induction bridge for Whole-builder exclusive runs. */
export function BridgeBurner() {
  const coil = (
    <View
      style={{
        width: 16,
        height: 16,
        borderRadius: 8,
        borderWidth: 1.5,
        borderColor: EXCLUSIVE_VIOLET,
        alignItems: "center",
        justifyContent: "center",
      }}
    >
      <View
        style={{
          width: 6,
          height: 6,
          borderRadius: 3,
          backgroundColor: EXCLUSIVE_VIOLET,
        }}
      />
    </View>
  );
  return (
    <View
      accessibilityElementsHidden
      style={{
        flexDirection: "row",
        alignItems: "center",
        paddingHorizontal: 5,
        paddingVertical: 3,
        borderRadius: 999,
        borderWidth: 1.4,
        borderColor: EXCLUSIVE_VIOLET,
        backgroundColor: EXCLUSIVE_TINT,
        marginRight: 8,
      }}
    >
      {coil}
      <View style={{ width: 6, height: 2, backgroundColor: EXCLUSIVE_VIOLET }} />
      {coil}
    </View>
  );
}
