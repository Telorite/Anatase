register({id:"faq",on:"message.created",needs:["state.get","state.put","reply"]},async (e: Message) => {
const text: string = (e.text ?? "").trim().toLowerCase()
if (e.kind !== "message" || e.topic !== "7" || !/^(тарифы|цены)\??$/.test(text)) return []
const key = "faq/" + e.topic
const until = await state.get(key)
if (typeof until === "number" && e.at < until) return []
return [["put", key, e.at + 60], ["reply", "Тарифы в закрепе"]]
})
