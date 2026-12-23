register({
  id: "social",
  on: "message.created",
  priority: 10,
  needs: ["interaction"]
}, async (e: Message) => {
  if (!e.user || !e.replyUser || e.replyUser === e.user) return []
  const verb = (e.text ?? "").trim().toLowerCase()
  if (verb !== "пожать руку" && verb !== "похвалить") return []
  return [["interaction", e.user, verb, e.replyUser]]
})
