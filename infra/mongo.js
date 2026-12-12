const admin = db.getSiblingDB("admin")
admin.auth(process.env.MONGO_INITDB_ROOT_USERNAME, process.env.MONGO_INITDB_ROOT_PASSWORD)
const hello = admin.runCommand({hello: 1})
if (hello.isreplicaset) {
  assert.commandWorked(rs.initiate({_id: "rs0", members: [{_id: 0, host: "mongo:27017"}]}))
}
quit(hello.setName === "rs0" && hello.isWritablePrimary ? 0 : 1)
