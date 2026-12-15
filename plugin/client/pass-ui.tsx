import { Text, View } from "react-native";
import type { PluginScreenProps } from "@getpaseo/plugin/client";

type Colors = PluginScreenProps["theme"]["colors"];

export const PASS_BRASS = "#c4a15d";
export const PASS_BRASS_BORDER = "rgba(196, 161, 93, 0.45)";
export const PASS_BRASS_TINT = "rgba(196, 161, 93, 0.13)";
export const HEAT_LAMP_TINT = "rgba(245, 176, 56, 0.09)";
export const EXCLUSIVE_VIOLET = "#8b5cf6";
export const EXCLUSIVE_TINT = "rgba(139, 92, 246, 0.11)";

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
export function PassTag({ label }: { label: string }) {
  return (
    <View
      style={{
        paddingHorizontal: 7,
        paddingVertical: 1.5,
        borderRadius: 999,
        borderWidth: 1,
        borderColor: PASS_BRASS_BORDER,
        backgroundColor: PASS_BRASS_TINT,
      }}
    >
      <Text
        style={{
          color: PASS_BRASS,
          fontSize: 10,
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
