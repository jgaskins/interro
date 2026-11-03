require "wait_group"
require "./spec_helper"
require "./config"

private def create_user(email = "user-#{UUID.random}@example.com", name = "Another User") : User
  UserQuery.new.create(email: email, name: name)
end

private def create_group(name = "Group #{UUID.random}")
  GroupQuery.new.create(name: name)
end

private def create_task(name = "Task #{UUID.random}")
  TaskQuery.new.create(name: name)
end

struct User
  include DB::Serializable

  getter id : UUID
  getter email : String
  getter name : String
  getter deactivated_at : Time?
  getter created_at : Time
  getter updated_at : Time

  @[DB::Field(ignore: true)]
  property groups : Array(Group)?
end

struct Group
  include DB::Serializable

  getter id : UUID
  getter name : String
  getter? active : Bool
  getter member_count : Int64
  getter created_at : Time
  getter updated_at : Time

  def_equals_and_hash id
end

struct GroupMembership
  include DB::Serializable

  @user_id : UUID
  @group_id : UUID

  getter id : UUID
  getter created_at : Time

  def user
    @user ||= UserQuery.new.with_id(@user_id).first
  end

  def group
    @group ||= GroupQuery.new.with_id(@group_id).first
  end
end

struct Task
  include DB::Serializable

  getter id : UUID
  getter name : String
  getter created_at : Time
end

struct GroupTask
  include DB::Serializable

  getter id : UUID
  getter group_id : UUID
  getter task_id : UUID
  getter created_at : Time
end

struct FakeUser
  include Interro::Model

  getter id : UUID
  getter name : String
  getter? active : Bool
end

struct Notification
  include Interro::Model

  getter id : UUID
  getter user_id : UUID
  getter title : String
  getter body : String
  getter read_at : Time?
  getter created_at : Time
end

struct UserQuery < Interro::QueryBuilder(User)
  table "users"

  def create(email : String, name : String)
    insert email: email, name: name
  end

  def create!(email : String, name : String)
    insert! email: email, name: name
  end

  def create(user_templates : Array(Template))
    insert user_templates.map(&.to_named_tuple)
  end

  def create!(user_templates : Array(Template))
    insert! user_templates.map(&.to_named_tuple)
  end

  def upsert(email : String, name : String)
    data = {email: email, name: name}
    insert data,
      on_conflict: Interro::ConflictHandler.new "email",
        do: Interro::Update.new(set: {name: name, updated_at: Time.utc})
  end

  def upsert(user_templates : Array(Template), name_on_conflict : String) : Array(User)
    insert user_templates.map(&.to_named_tuple),
      on_conflict: Interro::ConflictHandler.new("email",
        do: Interro::Update.new(set: {name: name_on_conflict}))
  end

  def upsert!(user_templates : Array(Template), name_on_conflict : String) : Int32
    insert! user_templates.map(&.to_named_tuple),
      on_conflict: Interro::ConflictHandler.new("email",
        do: Interro::Update.new(set: {name: name_on_conflict}))
  end

  def destroy(user : User)
    self
      .where(id: user.id)
      .delete
  end

  def find!(**attrs)
    find(**attrs) || raise Interro::NotFound.new("Cannot find a #{T} with attributes #{attrs.inspect}")
  end

  def with_id(id : UUID)
    where id: id
  end

  def with_name(name : String)
    where name: name
  end

  def ids
    subquery select: "id"
  end

  def with_name_in_any(names : Array(String))
    where "name = ANY($1)", [names]
  end

  def with_name_in_ten(names : Array(String))
    where "name IN ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)", names
  end

  def with_email(email : String)
    where email: email
  end

  def named_with_literal_dollar
    where "name = 'it''s $7'"
  end

  def with_id_in(subquery : Interro::QueryBuilder::Subquery)
    where id: subquery
  end

  def with_id_in_and_named(subquery : Interro::QueryBuilder::Subquery, name : String)
    where id: subquery, name: name
  end

  def registered_after(time : Time)
    where { |user| user.created_at > time }
  end

  def registered_before(time : Time)
    where { |user| user.created_at < time }
  end

  def registered_before_with_multiple_where_clauses(time : Time)
    where { |user| user.created_at < time }
      .where { |user| user.updated_at < time }
  end

  def registered_before_with_compound_where_clause(time : Time)
    where { |user| (user.created_at < time) & (user.updated_at < time) }
  end

  def in_reverse_chronological_order
    order_by(created_at: "desc")
  end

  def at_most(count : Int32)
    limit count
  end

  def offset_by(count : Int32)
    offset count
  end

  def change_name(user : User, name : String)
    self
      .where(id: user.id)
      .update(name: name)
  end

  def change_name_and_email(user : User, name : String, email : String)
    where(id: user.id, email: user.email).update(name: name, email: email)
  end

  def change_name!(user : User, name : String)
    where(id: user.id).update!(name: name)
  end

  def deactivate_all!(ids : Array(UUID))
    where(id: ids).update!(deactivated_at: Time.utc)
  end

  def with_id_in_kwargs(ids : Array(UUID))
    where id: ids
  end

  def with_id_in_block(ids : Array(UUID))
    where &.id.in? ids
  end

  def without_id_in_block(ids : Array(UUID))
    where &.id.not_in? ids
  end

  def with_id_and_name(id : UUID, name : String)
    where id: id, name: name
  end

  def delete_with_id_and_name(id : UUID, name : String)
    with_id_and_name(id, name).delete
  end

  def members_of_group(group : Group)
    members_of_group_with_id group.id
  end

  def active
    where deactivated_at: nil
  end

  def active_but_with_a_block
    where { |user| user.deactivated_at == nil }
  end

  def members_of_group(group : Group)
    where id: GroupMembershipQuery.new(self)
      .for(group_id: group.id)
      .subquery(select: "user_id")
  end

  def deactivate!(user : User)
    with_id(user.id).update deactivated_at: Time.utc
  end

  def search(term : String)
    where("name", "@@", "$1", [term])
  end

  def by_name_similarity_to(name : String)
    order_by "levenshtein(users.name, $1)", "ASC", [name]
  end

  def by_reversed_name
    order_by "reverse(users.name)", "ASC"
  end

  def distinct_names_in_order
    distinct(on: "users.name").order_by("users.name": :asc)
  end

  def distinct_by_name_similarity(term : String)
    distinct(on: "users.name")
      .order_by("levenshtein(users.name, $1)", "ASC", [term])
  end

  def distinct_by_placeholder
    # This is not allowed and raises ArgumentError.
    distinct(on: "levenshtein(users.name, $1)")
  end

  def count : Int64
    scalar("count(*)", as: Int64)
  end

  def lock_rows(*, skip_locked : Bool = false)
    for_update skip_locked: skip_locked
  end

  def delete_all
    # We protect against unscoped DELETE statements. In this case, it's actually
    # what we want.
    where("true").delete
  end

  record Template, email : String, name : String do
    protected def to_named_tuple
      {email: email, name: name}
    end
  end
end

struct GroupQuery < Interro::QueryBuilder(Group)
  table "groups"

  def create(name : String)
    insert name: name
  end

  def change_name(group : Group, name : String)
    where(id: group.id)
      .update(name: name)
  end

  def with_id(id : UUID) : self
    where id: id
  end

  def with_name(name : String) : self
    where "groups.name": name
  end

  def with_member(user)
    join_to_users
      .where("users.id": user.id)
  end

  def with_members
    columns = String.build do |str|
      select_columns str
      str << ", "
      UserQuery.new.select_columns str
    end

    join_to_users
      .fetch(columns, as: {Group, User})
  end

  def that_have_members
    group_memberships = GroupMembershipQuery.new(self)
    where_exists(
      id: group_memberships
        .where("#{group_memberships.sql_table_name}.group_id = groups.id")
        .subquery("group_id")
    )
  end

  def at_most(count : Int32)
    limit count
  end

  def in_alphanumeric_order
    order_by name: :asc
  end

  def increment_member_count(group : Group)
    where(id: group.id).update "member_count = member_count + 1"
  end

  def increment_member_count(group : Group, count : Int)
    where(id: group.id).update "member_count = member_count + $1", [count]
  end

  def increment_member_count!(group : Group)
    where(id: group.id).update! "member_count = member_count + 1"
  end

  def increment_member_count!(group : Group, count : Int)
    where(id: group.id).update! "member_count = member_count + $1", [count]
  end

  def scope_to(groups : Enumerable(Group))
    where id: groups.map(&.id)
  end

  def reload(group : Group) : Group
    with_id(group.id).first
  end

  private def join_to_users
    self
      .inner_join("group_memberships", as: "gm", on: "gm.group_id = groups.id")
      .inner_join("users", on: "gm.user_id = users.id")
  end
end

struct GroupMembershipQuery < Interro::QueryBuilder(GroupMembership)
  table "group_memberships"

  def for(group : Group)
    for group_id: group.id
  end

  def for(*, group_id : UUID)
    where group_id: group_id
  end

  def create(user : User, group : Group) : GroupMembership
    transaction do
      GroupQuery.new(self).increment_member_count group, 1
      insert user_id: user.id, group_id: group.id
    end
  end

  def user_ids
    subquery select: "user_id"
  end
end

struct TaskQuery < Interro::QueryBuilder(Task)
  table "tasks"

  def for(user : User)
    self
      .distinct(on: "tasks.id")
      .inner_join("group_tasks", as: "gt", on: "gt.task_id = tasks.id")
      .inner_join("groups", on: "gt.group_id = groups.id")
      .inner_join("group_memberships", as: "gm", on: "gm.group_id = groups.id")
      .inner_join("users", on: "gm.user_id = users.id")
      .where("users.id": user.id)
  end

  def create(name : String)
    insert name: name
  end
end

struct GroupTaskQuery < Interro::QueryBuilder(GroupTask)
  table "group_tasks"

  def create(group : Group, task : Task)
    insert group_id: group.id, task_id: task.id
  end
end

struct FakeUserQuery < Interro::QueryBuilder(FakeUser)
  table <<-SQL, as: "fake_users"
    (
      SELECT
        gen_random_uuid() id,
        md5(random()::text) name,
        generate_series % 2 = 0 active
      FROM generate_series(1, 1000)
    )
    SQL

  def active
    where "fake_users.active": true
  end
end

struct NotificationQuery < Interro::QueryBuilder(Notification)
  table "notifications"

  def find(id : UUID)
    where(id: id).first?
  end

  def for(user : User)
    where user_id: user.id
  end

  def in_reverse_chronological_order
    order_by(
      read_at: :desc_nulls_first,
      created_at: :asc,
    )
  end

  def create(user : User, title : String, body : String, read_at : Time? = nil)
    insert user_id: user.id, title: title, body: body, read_at: read_at
  end
end

describe Interro do
  describe Interro::QueryBuilder do
    query = UserQuery.new
    created_users = [] of User

    before_each do
      query.delete_all
      created_users = Array.new(11) { query.create email: UUID.random.to_s, name: UUID.random.to_s }
    end

    it "can insert a row" do
      email = "foo-#{UUID.random}@example.com"

      user = UserQuery.new.create(email: email, name: "Foo")

      user.should be_a User
      user.email.should eq email
      user.name.should eq "Foo"
    end

    it "can insert a row without returning it" do
      email = "foo-#{UUID.random}@example.com"

      result = UserQuery.new.create!(email: email, name: "Foo")
      user = UserQuery.new.find!(email: email)

      result.should eq true
      # Validating that it actually inserted the record
      user = UserQuery.new.find!(email: email)
      user.should be_a User
      user.email.should eq email
      user.name.should eq "Foo"
    end

    it "can insert many rows" do
      templates = Array.new(10) { |i|
        UserQuery::Template.new(email: "one-of-many.#{UUID.v7}", name: "User #{i}")
      }

      users = UserQuery.new.create(templates)

      users.map(&.email).should eq templates.map(&.email)
      users.map(&.name).should eq templates.map(&.name)
    end

    it "can insert many rows without returning them" do
      result = UserQuery.new.create!(Array.new(10) { |i|
        UserQuery::Template.new(email: "one-of-many.#{UUID.v7}", name: "User #{i}")
      })

      result.should eq 10
    end

    it "can upsert a row" do
      email = "foo-#{UUID.random}@example.com"
      user = UserQuery.new.create(email: email, name: "Foo")

      upserted = UserQuery.new.upsert(email: email, name: "Bar")

      UserQuery.new.find!(id: user.id).name.should eq "Bar"
    end

    it "can upsert multiple rows" do
      templates = [
        UserQuery::Template.new(email: "pip-#{UUID.random}@example.com", name: "Pip"),
        UserQuery::Template.new(email: "pat-#{UUID.random}@example.com", name: "Pat"),
      ]

      # No rows exist yet, so this only inserts; the conflict update does not run.
      inserted = query.upsert(templates, name_on_conflict: "ignored")
      inserted.map(&.name).should eq %w[Pip Pat]

      # Every row now conflicts on email, so the handler updates each name.
      upserted = query.upsert(templates, name_on_conflict: "Updated")
      upserted.map(&.id).should eq inserted.map(&.id)
      upserted.map(&.name).should eq %w[Updated Updated]
    end

    it "can upsert multiple rows without returning them" do
      templates = [
        UserQuery::Template.new(email: "ivy-#{UUID.random}@example.com", name: "Ivy"),
        UserQuery::Template.new(email: "jack-#{UUID.random}@example.com", name: "Jack"),
      ]

      # No rows exist yet, so this only inserts; the conflict update does not run.
      query.upsert!(templates, name_on_conflict: "ignored").should eq 2
      UserQuery.new.find!(email: templates[0].email).name.should eq "Ivy"

      # Every row now conflicts on email, so the handler updates each name.
      query.upsert!(templates, name_on_conflict: "Updated").should eq 2
      UserQuery.new.find!(email: templates[0].email).name.should eq "Updated"
      UserQuery.new.find!(email: templates[1].email).name.should eq "Updated"
    end

    it "can find a row" do
      email = "finduser-#{UUID.random}@example.com"
      created_user = UserQuery.new.create(email: email, name: "Find User")

      found_user = UserQuery.new.find!(email: email)

      found_user.email.should eq email
      found_user.name.should eq "Find User"
      found_user.id.should eq created_user.id
      found_user.created_at.should eq created_user.created_at
      found_user.updated_at.should eq created_user.updated_at
    end

    it "can handles comparisons with NULL" do
      active = query.create name: "Active", email: "active-#{UUID.random}@example.com"
      inactive = query.create name: "Inactive", email: "inactive-#{UUID.random}@example.com"
      query.deactivate! inactive

      active_users = query.active
      active_via_block = query.active_but_with_a_block

      active_users.should contain active
      active_users.should_not contain inactive
      active_via_block.to_a.should eq active_users.to_a
    end

    it "can build a query" do
      users = query
        .registered_before(created_users[7].created_at)
        .in_reverse_chronological_order
        .at_most(5)
        .to_a

      users.size.should eq 5
      users.should eq created_users[2...7].reverse
    end

    it "can limit and offset a query" do
      ordered = query
        .registered_before(created_users[7].created_at)
        .in_reverse_chronological_order

      ordered.at_most(5).to_a.should eq created_users[2...7].reverse

      paged = ordered.at_most(5).offset_by(1)
      paged.to_sql.should end_with %{OFFSET $2 LIMIT $3}
      paged.to_a.should eq created_users[1...6].reverse
    end

    it "can build a query with a compound where clause" do
      users = query
        .registered_before_with_compound_where_clause(created_users[7].created_at)
        .in_reverse_chronological_order
        .at_most(5)
        .to_a

      users.size.should eq 5
      users.should eq created_users[2...7].reverse
    end

    it "can build a query with multiple where clauses" do
      users = query
        .registered_before_with_multiple_where_clauses(created_users[7].created_at)
        .in_reverse_chronological_order
        .at_most(5)
        .to_a

      users.size.should eq 5
      users.should eq created_users[2...7].reverse
    end

    it "can build a query and get the first result" do
      user = query
        .registered_before_with_multiple_where_clauses(created_users[7].created_at)
        .in_reverse_chronological_order
        .first?

      user.should eq created_users[6]
    end

    it "can build a query with keyword args" do
      user = query
        .with_id(created_users[0].id)
        .with_name(created_users[0].name)
        .in_reverse_chronological_order
        .first?

      user.should eq created_users[0]
    end

    describe "#each (iterator)" do
      it "can return an iterator" do
        users = query
          .registered_after(created_users[7].created_at)
          .registered_before(created_users[10].created_at)
          .in_reverse_chronological_order
          .each
          .map(&.itself)
          .to_a

        users.size.should eq 2
        users.should eq created_users[8..9].reverse
      end

      it "binds the limit when iterating" do
        name = "Lazily Limited #{UUID.random}"
        3.times { create_user(name: name) }

        users = query.with_name(name).at_most(2).each.to_a

        users.size.should eq 2
      end

      it "uses concurrency-safe iterators" do
        iterator = UserQuery.new.each

        WaitGroup.wait do |wg|
          iterator.each_with_index do |user, index|
            wg.spawn do
              # If the iterator isn't concurrency-safe, one of these queries will
              # likely break due to the GroupQuery using the same connection.
              GroupQuery.new.with_member(user).to_a
            end
          end
        end
      end
    end

    it "can return results with a complex ORDER BY clause" do
      user = created_users[0]
      notifications = NotificationQuery.new
      read1 = notifications.create user,
        title: "Read",
        body: "This one's been read",
        read_at: Time.utc
      unread1 = notifications.create user,
        title: "Unread",
        body: "This one is unread"
      unread2 = notifications.create user,
        title: "Unread",
        body: "This one is also unread"
      read2 = notifications.create user,
        title: "Read",
        body: "This one is also read",
        read_at: Time.utc

      results = notifications
        .for(user)
        .in_reverse_chronological_order
        .to_a

      results.should eq [unread1, unread2, read2, read1]
    end

    it "can perform ORDER BY with args" do
      results = query.by_name_similarity_to(created_users.first.name).to_a

      results.first.should eq created_users.first
    end

    it "can perform ORDER BY on a raw expression with no args" do
      results = query.by_reversed_name.to_a.select { |user| created_users.includes? user }

      results.should eq created_users.sort_by(&.name.reverse)
    end

    it "can be used to return all values" do
      current_size = GroupQuery.new.size

      group = GroupQuery.new.create name: "First group"

      GroupQuery.new.size.should eq current_size + 1
      GroupQuery.new.should contain group
    end

    it "can join tables" do
      user = created_users[0]
      group = GroupQuery.new.create(name: "My Group")
      GroupMembershipQuery.new.create(user: user, group: group)

      groups = GroupQuery.new
        .with_member(user)
        .to_a

      groups.size.should eq 1
      groups.map(&.id).should contain group.id
    end

    it "can get distinct records" do
      user = create_user
      groups = Array.new(2) { create_group }
      groups.each do |group|
        GroupMembershipQuery.new.create user, group
      end
      tasks = Array.new(2) { create_task }
      groups.each do |group|
        tasks.each do |task|
          GroupTaskQuery.new.create group, task
        end
      end

      # Getting the list of tasks for a given user with the groups would look
      # like this:
      #
      # | User | Group | Task |
      # |------|-------|------|
      # | user | g1    | t1   |
      # | user | g1    | t2   |
      # | user | g2    | t1   |
      # | user | g2    | t2   |
      #
      # What we want is to return t1 and t2 only once each, so the size of the
      # result set should be 2.
      TaskQuery.new.for(user).size.should eq 2
    end

    it "can combine DISTINCT ON with ORDER BY" do
      create_user(name: "Distinct #{UUID.random}")

      matching = query.distinct_names_in_order

      matching.to_sql.should contain "DISTINCT ON (users.name, users.name)"
      matching.to_a.size.should be > 0
    end

    it "can combine DISTINCT ON with a parameterized ORDER BY" do
      user = create_user(name: "Similar #{UUID.random}")

      matching = query.distinct_by_name_similarity(user.name)

      # Note that both sites reference the same placeholder, which is required by Postgres.
      matching.to_sql.should contain "DISTINCT ON (users.name, levenshtein(users.name, $1))"
      matching.to_sql.should end_with "ORDER BY levenshtein(users.name, $1) ASC"
      matching.to_a.map(&.id).should contain user.id
    end

    it "rejects a placeholder in a DISTINCT ON expression" do
      expect_raises ArgumentError, "references $1" do
        query.distinct_by_placeholder
      end
    end

    describe "matching values in an array" do
      ids = [] of UUID

      before_each { ids = created_users.map(&.id).first(3) }

      it "can find a record with a value in an array" do
        user_ids = query
          .with_id_in_block(ids)
          .map(&.id)

        created_users.first(3).each do |user|
          user_ids.should contain user.id
        end

        user_ids.should_not contain created_users[3].id
      end

      it "can find a record without a value in an array" do
        excluded_users = query
          .without_id_in_block(ids)
          .to_a

        excluded_users.should_not contain created_users[0]
        excluded_users.should_not contain created_users[1]
        excluded_users.should_not contain created_users[1]
        excluded_users.should contain created_users[3]
      end

      it "can find records using keyword args" do
        user_ids = query
          .with_id_in_kwargs(ids)
          .map(&.id)
          .to_a

        created_users.first(3).each do |user|
          user_ids.should contain user.id
        end

        user_ids.should_not contain created_users[3].id
      end

      it "can find records using multiple keyword args" do
        users = query
          .with_id_and_name(id: created_users[0].id, name: created_users[0].name)

        users.size.should eq 1
        users.should contain created_users[0]
      end

      it "can find records using arrays as args" do
        users = query.with_name_in_any(created_users.first(3).map(&.name))

        users.size.should eq 3
        3.times { |i| users.should contain created_users[i] }
      end

      it "can delete records using multiple keyword args" do
        user = created_users[-1]

        query.delete_with_id_and_name(id: user.id, name: user.name)

        users = query.with_id_and_name(id: user.id, name: user.name)

        users.size.should eq 0
      end
    end

    it "can return scalar values" do
      query.count.should be_a Int64
    end

    it "can update records" do
      users = query.change_name(created_users[1], name: "Jamie")
      users.size.should eq 1

      user = users.first
      user.id.should eq created_users[1].id
      user.name.should eq "Jamie"
    end

    it "can update multiple fields" do
      new_name = "Jamie #{UUID.v7}"
      new_email = "jamie#{UUID.v7}@example.com"

      users = query.change_name_and_email(created_users[1], name: new_name, email: new_email)
      users.size.should eq 1

      user = users.first
      user.id.should eq created_users[1].id
      user.name.should eq new_name
      user.email.should eq new_email
    end

    it "can update records with SQL expressions" do
      group = create_group

      results = GroupQuery.new.increment_member_count(group).to_a
      results.size.should eq 1
      group = results.first

      group.member_count.should eq 1
    end

    it "can update a record without returning it" do
      user = created_users[1]
      new_name = "Jamie #{UUID.v7}"

      result = query.change_name!(user, name: new_name)

      result.should eq 1
      query.find!(id: user.id).name.should eq new_name
    end

    it "can update multiple records without returning them" do
      users = Array.new(3) { create_user }
      ids = users.map(&.id)

      result = query.deactivate_all!(ids)

      result.should eq 3
    end

    it "can update records with SQL expressions without returning them" do
      group = create_group

      result = GroupQuery.new.increment_member_count!(group)

      result.should eq 1
      GroupQuery.new.reload(group).member_count.should eq 1
    end

    it "can update records with parameterized SQL expressions without returning them" do
      group = create_group

      result = GroupQuery.new.increment_member_count!(group, 5)

      result.should eq 1
      GroupQuery.new.reload(group).member_count.should eq 5
    end

    it "can delete records" do
      deleted = query.create(email: "deleteme+#{UUID.random}@example.com", name: "Delete Me")
      not_deleted = query.create(email: "dontdeleteme+#{UUID.random}@example.com", name: "Don't Delete Me")

      # Nothing up my sleeves
      query.with_id(deleted.id).should contain deleted
      query.with_id(not_deleted.id).should contain not_deleted

      query.destroy deleted

      query.with_id(deleted.id).should be_empty
      query.with_id(not_deleted.id).should_not be_empty
      query.with_id(not_deleted.id).should contain not_deleted
    end

    it "binds a limit applied to one side of a compound query" do
      2.times { create_user(name: "Side LHS") }
      2.times { create_user(name: "Side RHS") }

      users = (query.with_name("Side LHS").at_most(1) | query.with_name("Side RHS")).to_a

      users.size.should eq 3
    end

    it "can run UNION queries" do
      lhs = Array.new(3) { create_user(name: "LHS") }
      rhs = Array.new(3) { create_user(name: "RHS") }
      excluded = create_user(name: "excluded")
      lhs_users = query.with_name("LHS")
      rhs_users = query.with_name("RHS")

      users = (lhs_users | rhs_users).to_a

      lhs.all? { |user| users.includes? user }.should eq true
      rhs.all? { |user| users.includes? user }.should eq true
      users.should_not contain excluded
    end

    it "can run INTERSECT queries" do
      both = create_user(name: "Both")
      only_lhs = create_user(name: "Both", email: "lhs-only-#{UUID.random}@example.com")

      users = (query.with_name("Both") & query.with_id(both.id)).to_a

      users.should contain both
      users.should_not contain only_lhs
    end

    it "renders compound queries to SQL" do
      compound = query.with_name("LHS") | query.with_name("RHS")

      compound.to_sql.should contain "UNION"
    end

    it "can limit compound queries" do
      2.times { create_user(name: "Limit LHS") }
      2.times { create_user(name: "Limit RHS") }

      users = (query.with_name("Limit LHS") | query.with_name("Limit RHS")).first(3).to_a

      users.size.should eq 3
    end

    describe "subqueries" do
      it "queries on membership in a set" do
        included = create_user(email: "included-#{UUID.random}")
        excluded = create_user(email: "excluded-#{UUID.random}")
        group = create_group
        another_group = create_group
        GroupMembershipQuery.new.create(user: included, group: group)
        GroupMembershipQuery.new.create(user: excluded, group: another_group)

        users = query.members_of_group(group).to_a

        users.should contain included
        users.should_not contain excluded
      end

      it "renders a subquery on its own" do
        subquery = UserQuery.new.with_name("Someone").ids

        subquery.to_sql.should eq %{SELECT id FROM users WHERE name = $1}
      end

      it "numbers a subquery's placeholders after the outer query's args" do
        carol = create_user(name: "Carol")
        create_user(name: "Carol")

        subquery = UserQuery.new.with_email(carol.email).with_name("Carol").ids
        matching = query.with_email(carol.email).with_id_in_and_named(subquery, "Carol")

        matching.to_sql.should end_with %{WHERE (email = $1) AND ((id IN (SELECT id FROM users WHERE (email = $2) AND (name = $3))) AND (name = $4))}
        matching.to_a.map(&.id).should eq [carol.id]
      end

      it "numbers a where_exists subquery's placeholders after the outer query's args" do
        heidi = create_user(name: "Heidi #{UUID.random}")
        group = create_group
        GroupMembershipQuery.new.create(user: heidi, group: group)

        membership = GroupMembershipQuery.new.for(group_id: group.id).user_ids
        matching = query.with_name(heidi.name).where_exists(id: membership)

        matching.to_sql.should end_with %{WHERE (name = $1) AND (id IN (SELECT user_id FROM group_memberships WHERE group_id = $2))}
        matching.to_a.map(&.id).should eq [heidi.id]
      end

      it "numbers a subquery from $1 even when its builder holds order_by args" do
        grace = create_user(name: "Grace")

        subquery = UserQuery.new
          .by_name_similarity_to("Grace")
          .with_email(grace.email)
          .ids
        matching = query.with_id_in(subquery)

        matching.to_sql.should end_with %{WHERE id IN (SELECT id FROM users WHERE email = $1)}
        matching.to_a.map(&.id).should eq [grace.id]
      end

      it "queries with WHERE EXISTS" do
        user = create_user(email: "included-#{UUID.random}")
        included = create_group
        excluded = create_group
        GroupMembershipQuery.new.create(user: user, group: included)

        groups = GroupQuery.new.that_have_members.to_a

        groups.should contain included
        groups.should_not contain excluded
      end
    end

    describe "composing raw where fragments" do
      it "renumbers multi-digit placeholders" do
        target = create_user(name: "MultiDigit 0")
        names = Array.new(10) { |i| "MultiDigit #{i}" }

        matching = query.with_email(target.email).with_name_in_ten(names)

        matching.to_sql.should end_with %{WHERE (email = $1) AND (name IN ($2, $3, $4, $5, $6, $7, $8, $9, $10, $11))}
        matching.to_a.should eq [target]
      end

      it "leaves $n inside string literals alone" do
        judy = create_user(name: "it's $7")

        matching = query.with_email(judy.email).named_with_literal_dollar

        matching.to_sql.should end_with %{WHERE (email = $1) AND (name = 'it''s $7')}
        matching.to_a.map(&.id).should eq [judy.id]
      end
    end

    it "numbers a merged query's placeholders after the receiving query's args" do
      erin = create_user(name: "Erin #{UUID.random}")

      matching = query.with_email(erin.email)
        .merge(UserQuery.new.with_name(erin.name).by_name_similarity_to(erin.name))

      matching.to_sql.should end_with %{WHERE (email = $1) AND (name = $2) ORDER BY levenshtein(users.name, $3) ASC}
      matching.to_a.map(&.id).should eq [erin.id]
    end

    it "can use arbitrary operators" do
      user = create_user(name: "Search User")

      UserQuery.new.search("search").should contain user
    end

    it "generates a correct any? query when the order by includes placeholder arguments" do
      user = create_user

      ordered = UserQuery.new.by_name_similarity_to(user.name)
      ordered.to_sql.should end_with %{ORDER BY levenshtein(users.name, $1) ASC}
      ordered.any?.should eq true
    end

    it "can check whether any records match" do
      user = create_user
      matching = UserQuery.new.with_id(user.id)
      empty = UserQuery.new.with_id(UUID.v7)

      matching.any?.should eq true
      matching.none?.should eq false
      empty.any?.should eq false
      empty.none?.should eq true
      # Check whether we can do it on an empty QueryBuilder
      UserQuery.new.any?.should eq true
      UserQuery.new.none?.should eq false
    end

    describe "transactions" do
      it "commits without error" do
        user = nil
        group = nil

        Interro.transaction do |txn|
          user = UserQuery[txn].create(name: "Transaction User", email: "user-#{UUID.random}@example.com")
          group = GroupQuery[txn].create(name: "Transaction Group")
        end

        if user && group
          UserQuery.new.with_id(user.id).first.should be_a User
          GroupQuery.new.with_id(group.id).first.should be_a Group
        else
          raise "One of these are nil and should not be: #{{user: user, group: group}}"
        end
      end

      it "rolls back if there is an error" do
        user = nil
        group = nil

        Interro.transaction do |txn|
          user = UserQuery[txn].create(name: "Transaction User", email: "user-#{UUID.random}@example.com")
          group = GroupQuery[txn].create(name: "Transaction Group")
          raise "hell"
        end
      rescue ex
        raise ex if ex.message != "hell" # Make sure we're rescuing the right exception
      ensure
        if user && group
          UserQuery.new.with_id(user.id).first?.should eq nil
          GroupQuery.new.with_id(group.id).first?.should eq nil
        else
          raise "One of these is nil and neither should be nil: #{{user: user, group: group}}"
        end
      end

      # This spec may seem silly, but transactions are isolated (the I in ACID)
      # so we need to be sure that reads happen within that bubble.
      it "reads its own writes" do
        group = GroupQuery.new.create name: "The Group"

        Interro.transaction do |txn|
          gq = GroupQuery[txn]

          gq.change_name(group, "The Same Group")
          GroupQuery.new.with_id(group.id).first.name.should eq "The Group"
          gq.with_id(group.id).first.name.should eq "The Same Group"
        end
      end

      it "runs a block after committing" do
        run = false

        Interro.transaction &.after_commit { run = true }

        run.should be_true
      end

      it "runs a block after rollback" do
        rolled_back = false
        committed = false
        count = 0
        error = nil

        begin
          Interro.transaction do |txn|
            txn.after_rollback do
              rolled_back = true
              count += 1
            end
            txn.after_commit { committed = true }

            raise "hell"
          end
        rescue ex
          error = ex
        end

        committed.should eq false
        rolled_back.should be_true
        count.should eq 1
        error.should be_a Exception
      end
    end

    describe "returning different types" do
      it "returns a tuple with objects of the given types" do
        group = create_group
        user = create_user
        GroupMembershipQuery.new.create(group: group, user: user)

        group_with_members = GroupQuery.new
          .with_members
          .map { |(g, u)| {g.id, u.id} }

        group_with_members.to_a.should contain({group.id, user.id})
      end
    end

    it "can lock records with FOR UPDATE" do
      user = create_user
      Interro.transaction do |txn1|
        fetched_user = UserQuery[txn1]
          .with_id(user.id)
          .lock_rows
          .to_sql
          .should end_with "FOR UPDATE"

        # Different transaction
        Interro.transaction do |txn2|
          UserQuery[txn1]
            .with_id(user.id)
            .lock_rows(skip_locked: true)
            .to_a
            .should eq [user]

          UserQuery[txn2] # note: different transaction
            .with_id(user.id)
            .lock_rows(skip_locked: true)
            .to_a
            .should be_empty
        end
      end
    end

    it "can select SQL expressions instead of just columns" do
      fake_user = FakeUserQuery.new.first

      fake_user.id.should be_a UUID
      fake_user.name.bytesize.should eq 32 # MD5 hexdigests are 32 bytes
    end

    it "uses the table alias" do
      FakeUserQuery.new
        .active
        .all?(&.active?)
        .should eq true
    end
  end
end

struct CreateUser < Interro::Query
  def call(email : String, name : String) : User
    write_one <<-SQL, email, name, as: User
      INSERT INTO users (email, name)
      VALUES ($1, $2)
      RETURNING *
    SQL
  end
end

struct UpdateUserName < Interro::Query
  def call(user : User, name : String) : User
    write_one <<-SQL, user.id, name, as: User
      UPDATE users
      SET name = $2
      WHERE id = $1
      RETURNING *
    SQL
  end
end

struct CreateGroup < Interro::Query
  def call(name : String) : Group
    write_one <<-SQL, name, as: Group
      INSERT INTO groups (name)
      VALUES ($1)
      RETURNING *
    SQL
  end
end

struct AddUserToGroup < Interro::Query
  def call(user : User, group : Group)
    write <<-SQL, user.id, group.id
      INSERT INTO group_memberships (user_id, group_id)
      VALUES ($1, $2)
    SQL
  end
end

struct AnyGroupsWithName < Interro::Query
  # Yes, this is a terribly contrived example, but we need something easy to
  # understand that exercises read_each.
  def call(name : String)
    sql = <<-SQL
      SELECT name
      FROM groups
    SQL

    read_each sql, as: {String} do |(group_name)|
      if group_name == name
        return true
      end
    end

    false
  end
end

struct GetUserWithGroups < Interro::Query
  def call(id : UUID) : User
    user = UserQuery.new
      .with_id(id)
      .first

    user.groups = read_all(<<-SQL, id, as: Group)
      SELECT DISTINCT g.*
      FROM groups g
      JOIN group_memberships m ON m.group_id = g.id
      WHERE m.user_id = $1
    SQL

    user
  end
end

describe Interro::Query do
  it "lets you subclass to write specialized queries" do
    user = CreateUser[email: "#{UUID.random}@example.com", name: UUID.random.to_s]

    updated_user = UpdateUserName[user, name: "Jamie"]

    updated_user.id.should eq user.id
    updated_user.name.should eq "Jamie"
  end

  it "can combine multiple DB operations into a cohesive query object" do
    user = CreateUser[email: "#{UUID.random}@example.com", name: "Jamie"]
    members = CreateGroup["Members"]
    admins = CreateGroup["Admins"]
    banned = CreateGroup["Banned"]
    AddUserToGroup[user, members]
    AddUserToGroup[user, admins]

    selected = GetUserWithGroups[user.id]

    if groups = selected.groups
      groups.should contain members
      groups.should contain admins
      groups.should_not contain banned
    else
      raise "GROUPS WERE NOT SET"
    end
  end

  it "can take a QueryBuilder do use its transaction" do
    Interro.transaction do |txn|
      CreateUser.new(UserQuery[txn]).@read_db.should eq txn.connection
    end

    CreateUser.new(UserQuery.new).@read_db.should eq Interro::CONFIG.read_db
  end

  it "can iterate over results as they're read from the DB" do
    group = CreateGroup[UUID.random.to_s]

    AnyGroupsWithName[group.name].should eq true
    AnyGroupsWithName[UUID.random.to_s].should eq false
  end
end
