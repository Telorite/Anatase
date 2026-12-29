register({id:"support",on:"message.created",needs:["reply"]},async (e: Message) => {
if (e.kind !== "message" || !e.text) return []
const normalized: string = await text.fold(e.text)
const match = normalized.includes("привет")
if (match === false) return []
return [["reply", "Поддержка → " + "@example_help"]]
})
